//! The default eve HTTP channel (`eve-channel/index.ts`).

use std::sync::Arc;

use adam_channel::audience::AudienceContext;
use adam_channel::compiled_channel::Channel;
use adam_channel::define_channel::{ChannelDefinition, define_channel};
use adam_channel::forwarded_principal::{
    ForwardedAssertion, ResolveForwardedPrincipalInput, resolve_forwarded_principal,
};
use adam_channel::http::{
    ChannelRequest, ChannelResponse, Outcome, json_error, json_error_with_id,
};
use adam_channel::route_context::{
    AgentInfoRouteResponse, RemoteAgentStreamHeadersInput, RemoteAgentStreamHeadersResolver,
    RouteDeliveryRuntime, RouteInvocationRuns, RouteSessionCreator, RouteSessionInput,
};
use adam_channel::routes::{
    RouteDefinition, RouteHandlerArgs, delete, get, head, patch, post, put,
};
use adam_channel::runtime::RunInputMessage;
use adam_channel::session::{SessionDeliveryOptions, SessionRespondOptions, SessionSendOptions};
use adam_channel::upload_policy::{UploadPolicy, UploadPolicyInput, merge_upload_policy};
use adam_channel_auth::{AuthFn, local_dev, route_auth, route_auth_with_agent_info_access};
use adam_protocol::baggage::{
    BaggageRead, read_conversation_baggage, read_forwarded_audience_baggage,
    read_forwarded_parent_session_baggage,
};
use adam_protocol::instrumentation::{
    FAIL_CLOSED_FORWARDED_TRACE_ASSERTION, ForwardedTraceAssertion, format_trace_content_ceiling,
};
use adam_protocol::routes::*;
use adam_protocol::traceparent::{parse_traceparent, read_agent_dispatch_trace_context};
use adam_protocol::{
    CancelCommand, CancelTurnResponse, CancelTurnResult, ClearResponse, CompactResponse,
    EVE_SESSION_ID_HEADER, EVE_STREAM_CONTROL_VERSION_QUERY, EVE_STREAM_FORMAT_HEADER,
    EVE_STREAM_TAIL_INDEX_HEADER, EVE_STREAM_VERSION_HEADER, ResetResponse, ResetSessionResult,
    RunMode, SessionAuthContext, SessionCapabilities, SessionMaintenanceResult, SessionParent,
    SessionSendCommandResult, SessionTraceContext,
};
use futures::StreamExt;
use http::StatusCode;

use crate::BoxError;
use crate::audience::default_eve_audience;
use crate::framework_routes::{
    FrameworkRoute, WORKFLOW_WEBHOOK_ROUTE_PATTERN, dispatch_framework_route,
    handle_expired_legacy_authorization,
};
use crate::host_context::merge_durable_context;
use crate::request::*;
use crate::support::*;
use crate::types::{EveAudience, EveChannelInput};

/// Builds the default eve HTTP channel. Default-export the result as your `agent/channels/eve.rs`
/// channel; reach for `define_channel` directly only for a custom transport.
pub fn eve_channel(input: EveChannelInput) -> Channel {
    try_eve_channel(input).unwrap_or_else(|error| panic!("{error}"))
}

/// [`eve_channel`] returning configuration errors instead of panicking.
pub fn try_eve_channel(input: EveChannelInput) -> Result<Channel, BoxError> {
    let upload_policy = Arc::new(merge_upload_policy(input.upload_policy.clone(), None)?);
    let cors = normalize_eve_cors(input.cors.as_ref());
    let turn_policy = input.turn_policy;
    let events = input.events.clone();
    let audience = input.audience.clone();
    let input = Arc::new(input);

    let definition = ChannelDefinition::<()>::new(routes(input.clone(), upload_policy))
        .cors(cors)
        .audience(move |classifier_input: &AudienceContext| {
            Ok(match &audience {
                None => default_eve_audience(classifier_input),
                Some(EveAudience::Constant(audience)) => *audience,
                Some(EveAudience::Classifier(classify)) => classify(classifier_input),
            })
        })
        .events(events);
    let definition = if input.upload_policy != UploadPolicyInput::Default {
        definition.upload_policy(input.upload_policy.clone())
    } else {
        definition
    };
    let definition = match input.fetch_file.clone() {
        Some(fetch) => definition.fetch_file(move |url, context| fetch(url, context)),
        None => definition,
    };
    let definition = match turn_policy {
        Some(policy) => definition.turn_policy(policy),
        None => definition,
    };
    Ok(define_channel(definition))
}

fn no_store(response: ChannelResponse) -> ChannelResponse {
    response.with_header("cache-control", "no-store")
}

/// Runs the route auth walk; `Err` carries the response to return early.
async fn authenticate(
    request: &ChannelRequest,
    auth: &[AuthFn],
) -> Result<Result<SessionAuthContext, ChannelResponse>, BoxError> {
    Ok(match route_auth(request, auth).await? {
        Outcome::Value(auth) => Ok(auth),
        Outcome::Response(response) => Err(response),
    })
}

macro_rules! try_response {
    ($expr:expr) => {
        match $expr {
            Ok(value) => value,
            Err(response) => return Ok(response),
        }
    };
}

fn failure(
    message: &str,
    error: &BoxError,
    session_id: Option<&str>,
    what: &str,
) -> ChannelResponse {
    let error_id = uuid::Uuid::new_v4().to_string();
    tracing::error!(error_id, session_id = ?session_id, error = %error, "{what}");
    json_error_with_id(StatusCode::INTERNAL_SERVER_ERROR, message, error_id)
}

/// Ownership is independent of on_message dispatch auth and forwarded payload claims.
async fn require_session_owner(
    input: &EveChannelInput,
    args: &RouteHandlerArgs,
    session_id: &str,
    caller: &SessionAuthContext,
) -> Result<(), ChannelResponse> {
    require_session_owner_with_expired_metadata(input, args, session_id, caller, false).await
}

async fn require_session_owner_with_expired_metadata(
    input: &EveChannelInput,
    args: &RouteHandlerArgs,
    session_id: &str,
    caller: &SessionAuthContext,
    include_expired: bool,
) -> Result<(), ChannelResponse> {
    if !input.enforce_session_ownership {
        return Ok(());
    }
    let denied = || no_store(json_error(StatusCode::FORBIDDEN, "Session access denied."));
    if caller.principal_type == "anonymous" || caller.principal_id.is_empty() {
        return Err(denied());
    }
    if include_expired {
        crate::studio_identity::validate_identity(caller).map_err(|_| denied())?;
    }
    let unavailable = || {
        no_store(json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Session ownership verification is unavailable.",
        ))
    };
    let Some(runs) = args.extensions.get::<RouteInvocationRuns>() else {
        return Err(unavailable());
    };
    let lookup = if include_expired {
        runs.0.metadata(session_id).await
    } else {
        runs.0.get(session_id).await
    };
    let run = match lookup {
        Ok(run) => run,
        Err(adam_channel::invocation::InvocationRunError::NotFound(_)) if include_expired => {
            return Err(no_store(json_error(
                StatusCode::NOT_FOUND,
                "Session not found.",
            )));
        }
        Err(adam_channel::invocation::InvocationRunError::Other(error)) => {
            tracing::error!(error = %error, "session ownership lookup failed");
            return Err(unavailable());
        }
        Err(_) => return Err(denied()),
    };
    crate::studio_identity::validate_identity(caller).map_err(|_| denied())?;
    let owner = adam_channel::invocation::invocation_owner_key(Some(caller));
    if run
        .attributes
        .get(adam_channel::invocation::SESSION_OWNER_ATTRIBUTE)
        != Some(&owner)
    {
        return Err(denied());
    }
    Ok(())
}

/// Whether `refusal` is only about a session of `caller` that ended and kept no content. The
/// caller may know that it ended, so that they can go on in a new one.
async fn owns_expired_session(
    input: &EveChannelInput,
    args: &RouteHandlerArgs,
    session_id: &str,
    caller: &SessionAuthContext,
    refusal: &ChannelResponse,
) -> bool {
    refusal.status == StatusCode::FORBIDDEN
        && require_session_owner_with_expired_metadata(input, args, session_id, caller, true)
            .await
            .is_ok()
}

/// The refusal of a message that the session did not take.
fn session_not_active(retryable: bool) -> ChannelResponse {
    no_store(ChannelResponse::json(
        StatusCode::CONFLICT,
        &serde_json::json!({
            "code": if retryable { "session_not_ready" } else { "session_not_active" },
            "error": if retryable { "The session is not ready to accept messages yet." } else { "The session is no longer active." },
            "ok": false,
        }),
    ))
}

async fn session_request_auth(
    request: &ChannelRequest,
    auth: &[AuthFn],
) -> Result<Result<SessionAuthContext, ChannelResponse>, BoxError> {
    let modern = match delivery_profile(request) {
        Ok(modern) => modern,
        Err(response) => return Ok(Err(response)),
    };
    Ok(authenticate(request, auth).await?.map_err(|response| {
        if modern {
            delivery_rejection(response, "DELIVERY_NOT_AUTHORIZED")
        } else {
            response
        }
    }))
}

async fn require_delivery_session(
    session: &adam_channel::session::Session,
) -> Result<(), ChannelResponse> {
    if !session.runtime().supports_delivery_publication() {
        return Err(delivery_rejection(
            json_error(StatusCode::CONFLICT, "Delivery publication is unavailable."),
            "DELIVERY_PROFILE_UNSUPPORTED",
        ));
    }
    match session
        .runtime()
        .has_session_publication_baseline(&session.id)
        .await
    {
        Ok(true) => Ok(()),
        Ok(false) => Err(delivery_rejection(
            json_error(
                StatusCode::CONFLICT,
                "Session has no delivery publication baseline.",
            ),
            "DELIVERY_SESSION_UNSUPPORTED",
        )),
        Err(error) => Err(failure(
            "Session delivery state is unavailable.",
            &error,
            Some(&session.id),
            "delivery baseline lookup failed",
        )),
    }
}

fn delivery_accepted(delivery: &adam_channel::delivery::Delivery) -> ChannelResponse {
    let receipt = delivery.receipt();
    accepted_response(
        &receipt.session_id,
        Some(&receipt.delivery_id),
        delivery.acknowledgement(),
    )
    .with_header(EVE_STREAM_VERSION_HEADER, "27")
}

async fn delivery_control_route(
    operation: &str,
    request: &ChannelRequest,
    session: adam_channel::session::Session,
    auth: SessionAuthContext,
) -> ChannelResponse {
    use adam_channel::delivery::{CancelTarget, DeliveryControl, DeliveryControlOptions};
    if let Err(response) = require_delivery_session(&session).await {
        return response;
    }
    let mut payload = match parse_optional_json_request(request) {
        Ok(payload) => payload,
        Err(response) => return delivery_rejection(response, "DELIVERY_INVALID_INPUT"),
    };
    let key = match delivery_idempotency_key(&payload) {
        Ok(key) => key,
        Err(response) => return response,
    };
    payload.remove("idempotencyKey");
    let allowed: &[&str] = match operation {
        "cancel" => &["turnId", "taskId", "tasks"],
        "end" | "reset" => &["reason"],
        _ => &[],
    };
    if payload.keys().any(|key| !allowed.contains(&key.as_str())) {
        return delivery_rejection(
            json_error(
                StatusCode::BAD_REQUEST,
                "Unexpected delivery control field.",
            ),
            "DELIVERY_INVALID_INPUT",
        );
    }
    let no_turn = payload
        .get("turnId")
        .is_some_and(serde_json::Value::is_null);
    if no_turn {
        payload.remove("turnId");
    }
    let parsed_request = request.clone().with_json_body(&payload);
    let action = match operation {
        "cancel" => match parse_cancel_turn_body(&parsed_request) {
            Ok(body) => DeliveryControl::Cancel {
                target: if no_turn {
                    CancelTarget::NoTurn
                } else {
                    body.turn_id.map(CancelTarget::Exact).unwrap_or_default()
                },
                task_id: body.task_id,
                tasks: body.tasks,
            },
            Err(response) => return delivery_rejection(response, "DELIVERY_INVALID_INPUT"),
        },
        "clear" => DeliveryControl::Clear,
        "compact" => DeliveryControl::Compact,
        "end" | "reset" => match parse_reset_body(&parsed_request) {
            Ok(reason) => DeliveryControl::End { reason },
            Err(response) => return delivery_rejection(response, "DELIVERY_INVALID_INPUT"),
        },
        _ => {
            return delivery_rejection(
                json_error(StatusCode::BAD_REQUEST, "Unknown delivery control."),
                "DELIVERY_INVALID_INPUT",
            );
        }
    };
    let options = DeliveryControlOptions {
        auth: Some(Some(auth)),
        delivery_id: key.as_deref().map(delivery_id_from_key),
        idempotency_key: key,
    };
    match session.control_delivery(action, options).await {
        Ok(delivery) => delivery_accepted(&delivery),
        Err(error) => failure(
            "Delivery control could not be acknowledged.",
            &error,
            Some(&session.id),
            "delivery control dispatch failed",
        ),
    }
}

fn accepted_response(
    session_id: &str,
    delivery_id: Option<&str>,
    receipt: Option<&adam_protocol::AcceptedDeliveryReceipt>,
) -> ChannelResponse {
    let mut body = serde_json::json!({ "ok": true, "sessionId": session_id, "status": "accepted" });
    if let Some(delivery_id) = delivery_id {
        body["deliveryId"] = serde_json::Value::String(delivery_id.to_string());
    }
    if let Some(receipt) = receipt.filter(|receipt| receipt.belongs_to(session_id)) {
        body["receipt"] = serde_json::to_value(receipt).expect("receipt has string fields");
    }
    no_store(ChannelResponse::json(StatusCode::ACCEPTED, &body))
        .with_header(EVE_SESSION_ID_HEADER, session_id)
}

fn accepted_creation_response(session_id: &str, operation_id: Option<&str>) -> ChannelResponse {
    match operation_id {
  Some(operation)=>no_store(ChannelResponse::json(StatusCode::ACCEPTED,&serde_json::json!({"ok":true,"sessionId":session_id,"status":"accepted","operationId":operation}))).with_header(EVE_SESSION_ID_HEADER,session_id),
  None=>accepted_response(session_id,None,None),
 }
}
fn routes(input: Arc<EveChannelInput>, upload_policy: Arc<UploadPolicy>) -> Vec<RouteDefinition> {
    let legacy_connection_callback =
        format!("{EVE_ROUTE_PREFIX}/connections/:name/callback/:token");
    let mut routes = vec![
        get(EVE_HEALTH_ROUTE_PATH, |_, _| async {
            Ok(health_response())
        }),
        head(EVE_HEALTH_ROUTE_PATH, |_, _| async {
            Ok(health_response())
        }),
        get(EVE_INFO_ROUTE_PATH, {
            let input = input.clone();
            move |request, args| {
                let input = input.clone();
                async move {
                    let auth =
                        match route_auth_with_agent_info_access(&request, &input.auth).await? {
                            Outcome::Value(auth) => auth,
                            Outcome::Response(response) => return Ok(response),
                        };
                    let allowed = match auth.allow_agent_info {
                        Some(allow) => allow,
                        None if matches!(
                            auth.caller.principal_type.as_str(),
                            "service" | "runtime" | "local-dev"
                        ) =>
                        {
                            true
                        }
                        None if input.auth.iter().any(AuthFn::is_local_dev) => {
                            local_dev().call(request.clone()).await?.is_some()
                        }
                        None => false,
                    };
                    if !allowed {
                        return Ok(no_store(ChannelResponse::json(
                            StatusCode::FORBIDDEN,
                            &serde_json::json!({
                                "ok": false, "code": AGENT_INFO_FORBIDDEN_CODE, "error": AGENT_INFO_FORBIDDEN_MESSAGE,
                            }),
                        )));
                    }
                    let Some(respond) = args.extensions.get::<AgentInfoRouteResponse>() else {
                        return Ok(json_error(
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "Agent info route requires internal channel dispatch context.",
                        ));
                    };
                    respond.respond().await
                }
            }
        }),
        get(legacy_connection_callback.clone(), |_, _| {
            handle_expired_legacy_authorization()
        }),
        post(legacy_connection_callback, |_, _| {
            handle_expired_legacy_authorization()
        }),
        get(EVE_CONNECTION_CALLBACK_ROUTE_PATTERN, |request, args| {
            dispatch_framework_route(FrameworkRoute::ConnectionCallback, request, args)
        }),
        post(EVE_CONNECTION_CALLBACK_ROUTE_PATTERN, |request, args| {
            dispatch_framework_route(FrameworkRoute::ConnectionCallback, request, args)
        }),
        post(EVE_ACTIVITY_ROUTE_PATTERN, |request, args| {
            dispatch_framework_route(FrameworkRoute::Activity, request, args)
        }),
        get(EVE_OAUTH_CALLBACK_ROUTE_PATH, |request, args| {
            dispatch_framework_route(FrameworkRoute::OAuthCallback, request, args)
        }),
        post(EVE_CALLBACK_ROUTE_PATTERN, |request, args| {
            dispatch_framework_route(FrameworkRoute::SessionCallback, request, args)
        }),
        post(EVE_TASK_INPUT_ROUTE_PATTERN, {
            let input = input.clone();
            move |request, args| {
                let input = input.clone();
                async move {
                    let request = match crate::workflow_responder::authenticate_workflow_responder(
                        request,
                        &input.auth,
                    )
                    .await
                    {
                        Ok(request) => request,
                        Err(response) => return Ok(response),
                    };
                    dispatch_framework_route(FrameworkRoute::TaskInput, request, args).await
                }
            }
        }),
        get(WORKFLOW_WEBHOOK_ROUTE_PATTERN, |request, args| {
            dispatch_framework_route(FrameworkRoute::WorkflowWebhook, request, args)
        }),
        post(WORKFLOW_WEBHOOK_ROUTE_PATTERN, |request, args| {
            dispatch_framework_route(FrameworkRoute::WorkflowWebhook, request, args)
        }),
        put(WORKFLOW_WEBHOOK_ROUTE_PATTERN, |request, args| {
            dispatch_framework_route(FrameworkRoute::WorkflowWebhook, request, args)
        }),
        patch(WORKFLOW_WEBHOOK_ROUTE_PATTERN, |request, args| {
            dispatch_framework_route(FrameworkRoute::WorkflowWebhook, request, args)
        }),
        delete(WORKFLOW_WEBHOOK_ROUTE_PATTERN, |request, args| {
            dispatch_framework_route(FrameworkRoute::WorkflowWebhook, request, args)
        }),
    ];

    routes.push(post(EVE_SESSION_ROUTE_PATH, {
        let input = input.clone();
        let upload_policy = upload_policy.clone();
        move |request, args| {
            create_session_route(input.clone(), upload_policy.clone(), request, args)
        }
    }));
    routes.push(post(EVE_SESSION_ROUTE_PATTERN, {
        let input = input.clone();
        let upload_policy = upload_policy.clone();
        move |request, args| {
            session_message_route(input.clone(), upload_policy.clone(), request, args)
        }
    }));
    routes.push(post(EVE_SESSION_CANCEL_ROUTE_PATTERN, {
        let input = input.clone();
        move |request, args| cancel_route(input.clone(), request, args)
    }));
    routes.push(post(EVE_SESSION_COMPACT_ROUTE_PATTERN, {
        let input = input.clone();
        move |request, args| compact_route(input.clone(), request, args)
    }));
    routes.push(post(EVE_SESSION_CLEAR_ROUTE_PATTERN, {
        let input = input.clone();
        move |request, args| clear_route(input.clone(), request, args)
    }));
    for (path, operation) in [
        (EVE_SESSION_END_ROUTE_PATTERN, "end"),
        (EVE_SESSION_RESET_ROUTE_PATTERN, "reset"),
    ] {
        routes.push(post(path, {
            let input = input.clone();
            move |request, args| end_route(input.clone(), request, args, operation)
        }));
    }
    routes.push(get(EVE_SESSION_STREAM_ROUTE_PATTERN, {
        let input = input.clone();
        move |request, args| stream_route(input.clone(), request, args)
    }));
    routes.push(get(EVE_SUBAGENT_STREAM_ROUTE_PATTERN, {
        let input = input.clone();
        move |request, args| subagent_stream_route(input.clone(), request, args)
    }));
    routes.push(get(EVE_DESCENDANT_STREAM_ROUTE_PATTERN, {
        let input = input.clone();
        move |request, args| descendant_stream_route(input.clone(), request, args)
    }));
    routes
}

async fn create_session_route(
    input: Arc<EveChannelInput>,
    upload_policy: Arc<UploadPolicy>,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let modern = try_response!(delivery_profile(&request));
    let auth_result = try_response!(session_request_auth(&request, &input.auth).await?);
    let payload =
        try_response!(
            parse_optional_json_request(&request).map_err(|response| if modern {
                delivery_rejection(response, "DELIVERY_INVALID_INPUT")
            } else {
                response
            })
        );
    try_response!(validate_native_remote_create_contract(&payload).map_err(no_store));
    try_response!(
        reject_session_continuation_token(&payload).map_err(|response| if modern {
            delivery_rejection(response, "DELIVERY_INVALID_INPUT")
        } else {
            response
        })
    );
    let forwarded = try_response!(
        resolve_forwarded_principal(ResolveForwardedPrincipalInput {
            trusted_forwarders: input.trusted_forwarders.as_ref(),
            forwarder: &auth_result,
            payload: &payload,
        })
        .await
    );
    let body = try_response!(parse_create_body(&payload).map_err(|response| if modern {
        delivery_rejection(response, "DELIVERY_INVALID_INPUT")
    } else {
        response
    }));
    if modern && (payload.contains_key("answers") || payload.contains_key("deliveryId")) {
        return Ok(delivery_rejection(
            json_error(
                StatusCode::BAD_REQUEST,
                "Initial delivery requires a message.",
            ),
            "DELIVERY_INVALID_INPUT",
        ));
    }
    if modern && payload.contains_key("idempotencyKey") {
        return Ok(delivery_rejection(
            json_error(
                StatusCode::BAD_REQUEST,
                "idempotencyKey is only supported for an existing session.",
            ),
            "DELIVERY_INVALID_INPUT",
        ));
    }
    let modern_source = if modern {
        match args.extensions.get::<RouteDeliveryRuntime>() {
            Some(service) if service.runtime.supports_delivery_publication() => {
                Some(service.clone())
            }
            _ => {
                return Ok(delivery_rejection(
                    json_error(StatusCode::CONFLICT, "Delivery publication is unavailable."),
                    "DELIVERY_PROFILE_UNSUPPORTED",
                ));
            }
        }
    } else {
        None
    };
    let initial_delivery = modern_source
        .as_ref()
        .filter(|_| body.message.is_some())
        .map(|service| {
            adam_channel::delivery_metadata::create_channel_delivery_metadata(&service.source)
        });

    if modern && body.operation_id.is_some() {
        return Ok(delivery_rejection(
            json_error(
                StatusCode::BAD_REQUEST,
                "Use the legacy create operationId or the delivery profile, not both.",
            ),
            "DELIVERY_INVALID_INPUT",
        ));
    }
    let baggage = request.header("baggage");
    let forwarded_parent_session = match &body.callback {
        None => BaggageRead::Absent,
        Some(_) => read_forwarded_parent_session_baggage(baggage),
    };
    let mut parent: Option<SessionParent> = None;
    match forwarded_parent_session {
        BaggageRead::Value(lineage) => {
            if Some(lineage.call_id.as_str()) != body.callback.as_ref().map(|c| c.call_id.as_str())
            {
                tracing::warn!(forwarder = %auth_result.principal_id, "ignoring remote parent lineage with a mismatched callback");
            } else {
                let mut accepted = forwarded.accepted();
                if !accepted && let Some(trusted) = &input.trusted_forwarders {
                    match trusted(&auth_result, &ForwardedAssertion { principal: None }).await {
                        Ok(value) => accepted = value,
                        Err(error) => {
                            let error_id = uuid::Uuid::new_v4().to_string();
                            tracing::error!(error_id, forwarder = %auth_result.principal_id, error = %error, "trustedForwarders handler failed");
                            return Ok(json_error_with_id(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "trustedForwarders handler failed.",
                                error_id,
                            ));
                        }
                    }
                }
                if accepted {
                    parent = Some(lineage);
                } else {
                    tracing::warn!(forwarder = %auth_result.principal_id, "ignoring remote parent lineage from an untrusted forwarder");
                }
            }
        }
        BaggageRead::Malformed => {
            tracing::warn!(forwarder = %auth_result.principal_id, "ignoring malformed remote parent lineage");
        }
        BaggageRead::Absent => {}
    }

    let transport_parent_trace_context = match &body.callback {
        None => None,
        Some(_) => parse_traceparent(request.header("traceparent")),
    };
    let parsed_parent_trace_context = match &body.callback {
        None => None,
        Some(_) => read_agent_dispatch_trace_context(
            request.header("tracestate"),
            transport_parent_trace_context.as_ref(),
        )
        .or_else(|| transport_parent_trace_context.clone()),
    };

    if let Some(rejection) = check_upload_policy(body.message.as_ref(), &upload_policy) {
        return Ok(rejection);
    }

    if body.operation_id.is_some() && forwarded.auth().principal_type == "anonymous" {
        return Ok(json_error(
            StatusCode::BAD_REQUEST,
            "operationId requires an authenticated principal.",
        ));
    }
    if crate::studio_identity::validate_identity(forwarded.auth()).is_err() {
        return Ok(no_store(json_error(
            StatusCode::FORBIDDEN,
            "Session access denied.",
        )));
    }
    let operation_token = body
        .operation_id
        .as_ref()
        .map(|operation_id| derive_operation_continuation_token(forwarded.auth(), operation_id));
    if let Some(token) = &operation_token
        && let Some(owner) = (args.resolve_session)(token).await?
    {
        try_response!(require_session_owner(&input, &args, &owner.id, &auth_result).await);
        return Ok(accepted_creation_response(
            &owner.id,
            body.operation_id.as_deref(),
        ));
    }

    let forwarded_trace_assertion = match &transport_parent_trace_context {
        None => BaggageRead::Absent,
        Some(_) => read_forwarded_audience_baggage(baggage),
    };
    let accepts_forwarded_trace_policy = forwarded.accepted()
        && transport_parent_trace_context
            .as_ref()
            .is_some_and(|context| context.trace_flags & 1 == 1);
    let accepted_forwarded_trace_policy: Option<ForwardedTraceAssertion> =
        if !accepts_forwarded_trace_policy {
            None
        } else {
            match &forwarded_trace_assertion {
                BaggageRead::Value(assertion) => Some(*assertion),
                BaggageRead::Malformed => Some(FAIL_CLOSED_FORWARDED_TRACE_ASSERTION),
                BaggageRead::Absent => None,
            }
        };
    let mut parent_trace_context: Option<SessionTraceContext> = parsed_parent_trace_context
        .as_ref()
        .map(|context| SessionTraceContext {
            decision: None,
            forwarded_trace_policy: None,
            span_id: context.span_id.clone(),
            trace_flags: context.trace_flags,
            trace_id: context.trace_id.clone(),
        });
    if let (Some(policy), Some(context)) =
        (&accepted_forwarded_trace_policy, &mut parent_trace_context)
    {
        context.forwarded_trace_policy = Some(*policy);
    }
    match &forwarded_trace_assertion {
        BaggageRead::Malformed => {
            tracing::warn!(forwarder = %auth_result.principal_id, "using metadata-only policy for malformed forwarded audience baggage");
        }
        BaggageRead::Value(assertion) => {
            if accepted_forwarded_trace_policy.is_some() {
                tracing::info!(
                    audience = assertion.origin_audience.as_str(),
                    ceiling = %format_trace_content_ceiling(assertion.ceiling),
                    forwarder = %auth_result.principal_id,
                    "accepted forwarded trace policy"
                );
            } else {
                tracing::warn!(forwarder = %auth_result.principal_id, "ignoring forwarded trace policy without an accepted sampled principal");
            }
        }
        BaggageRead::Absent => {}
    }

    let message_result = match &body.message {
        None => OnMessageOutcome {
            auth: forwarded.auth().clone().into(),
            context: None,
            history: None,
            title: None,
        },
        Some(message) => try_response!(
            resolve_on_message(ResolveOnMessageInput {
                auth: Some(forwarded.auth().clone()),
                config: &input,
                message: message.clone(),
                request: &request,
                session_id: None,
            })
            .await
        ),
    };
    let Some(create_session) = args.extensions.get::<RouteSessionCreator>() else {
        return Ok(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Session creation requires internal channel dispatch context.",
        ));
    };
    let capabilities = body.capabilities.or(match body.mode {
        Some(RunMode::Task) => None,
        _ => Some(SessionCapabilities {
            request_input: Some(true),
        }),
    });
    let run_input = RouteSessionInput {
        delivery: initial_delivery.clone(),
        task_delivery_policy: body.task_delivery_policy,
        activity_observer: body.activity_observer.clone(),
        audience_auth: Some(Some(auth_result.clone())),
        auth: message_result.auth.clone(),
        capabilities,
        callback: body.callback.clone(),
        continuation_token: operation_token,
        initiator_auth: forwarded
            .initiator_auth()
            .map(|initiator| Some(initiator.clone())),
        input: RunInputMessage {
            input_text: None,
            message: body.message.clone(),
            context: merge_durable_context(
                message_result.context.clone(),
                body.durable_context.as_ref(),
            ),
            history: message_result.history.clone(),
            output_schema: body.output_schema.clone(),
            client_context: body.context.clone(),
            state: None,
        },
        mode: body.mode.unwrap_or(RunMode::Conversation),
        conversation_id: match &body.callback {
            None => None,
            Some(_) => read_conversation_baggage(baggage),
        },
        parent,
        parent_trace_context,
        title: message_result.title.clone(),
        ..Default::default()
    };
    match create_session.create(run_input).await {
        Ok(handle) => {
            if let Some(service) = modern_source {
                match service
                    .runtime
                    .has_session_publication_baseline(&handle.session_id)
                    .await
                {
                    Ok(true) => {}
                    _ => {
                        return Ok(json_error(
                            StatusCode::SERVICE_UNAVAILABLE,
                            "Session was accepted but its delivery publication is unavailable.",
                        )
                        .with_header(EVE_SESSION_ID_HEADER, &handle.session_id));
                    }
                }
                return Ok(accepted_response(
                    &handle.session_id,
                    initial_delivery
                        .as_ref()
                        .map(|delivery| delivery.delivery_id.as_str()),
                    None,
                )
                .with_header(EVE_STREAM_VERSION_HEADER, "27"));
            }
            Ok(accepted_creation_response(
                &handle.session_id,
                body.operation_id.as_deref(),
            ))
        }
        Err(error) => Ok(failure(
            "Failed to create the session.",
            &error,
            None,
            "session-create request failed",
        )),
    }
}

async fn session_message_route(
    input: Arc<EveChannelInput>,
    upload_policy: Arc<UploadPolicy>,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let modern = try_response!(delivery_profile(&request));
    let auth_result = try_response!(session_request_auth(&request, &input.auth).await?);
    let session_id = try_response!(require_session_id(&args.params));
    if let Err(response) = require_session_owner(&input, &args, &session_id, &auth_result).await {
        return Ok(if modern {
            delivery_rejection(response, "DELIVERY_NOT_AUTHORIZED")
        } else if owns_expired_session(&input, &args, &session_id, &auth_result, &response).await {
            session_not_active(false)
        } else {
            response
        });
    }
    let payload = try_response!(parse_json_request(&request).map_err(|response| if modern {
        delivery_rejection(response, "DELIVERY_INVALID_INPUT")
    } else {
        response
    }));
    let forwarded = try_response!(
        resolve_forwarded_principal(ResolveForwardedPrincipalInput {
            trusted_forwarders: input.trusted_forwarders.as_ref(),
            forwarder: &auth_result,
            payload: &payload,
        })
        .await
    );
    let modern_key = if modern {
        try_response!(delivery_idempotency_key(&payload))
    } else {
        None
    };
    let body = if modern {
        try_response!(parse_delivery_message_body(&payload))
    } else {
        try_response!(parse_session_message_body(&payload))
    };
    if modern {
        try_response!(require_delivery_session(&(args.attach_session)(&session_id)).await);
    }
    if body.delivery_id.is_some() && forwarded.auth().principal_type == "anonymous" {
        return Ok(json_error(
            StatusCode::BAD_REQUEST,
            "deliveryId requires an authenticated principal.",
        ));
    }
    if let Some(rejection) = check_upload_policy(body.message.as_ref(), &upload_policy) {
        return Ok(rejection);
    }

    let mut context = None;
    let mut history = None;
    let mut title = None;
    let mut dispatch_auth = Some(forwarded.auth().clone());
    if let Some(message) = &body.message {
        let message_result = try_response!(
            resolve_on_message(ResolveOnMessageInput {
                auth: Some(forwarded.auth().clone()),
                config: &input,
                message: message.clone(),
                request: &request,
                session_id: Some(&session_id),
            })
            .await
        );
        context = message_result.context;
        history = message_result.history;
        title = message_result.title;
        dispatch_auth = message_result.auth;
    }

    let session = (args.attach_session)(&session_id);
    let delivery = SessionDeliveryOptions {
        idempotency_key: modern_key.clone(),
        delivery_id: if modern {
            modern_key.as_deref().map(delivery_id_from_key)
        } else {
            body.delivery_id.as_ref().map(|id| {
                format!(
                    "eve:browser:{}",
                    crate::request::derive_operation_continuation_token(forwarded.auth(), id)
                )
            })
        },
        activity_observer: body.activity_observer.clone(),
        auth: dispatch_auth,
        callback: body.callback.clone(),
        context: merge_durable_context(context, body.durable_context.as_ref()),
        output_schema: body.output_schema.clone(),
        client_context: body.context.clone(),
    };
    if modern {
        let result = match body.input_responses.clone() {
            None => {
                session
                    .send_delivery(
                        body.message.clone().expect("parsed message"),
                        SessionSendOptions {
                            history: history.clone(),
                            delivery,
                            title,
                            turn_policy: body.turn_policy,
                            task_delivery_policy: body.task_delivery_policy,
                        },
                    )
                    .await
            }
            Some(responses) => session.respond_delivery(responses, delivery).await,
        };
        return Ok(match result {
            Ok(delivery) => delivery_accepted(&delivery),
            Err(error) => failure(
                "Delivery could not be acknowledged.",
                &error,
                Some(&session_id),
                "delivery message dispatch failed",
            ),
        });
    }
    let result = match body.input_responses {
        None => {
            session
                .send(
                    body.message
                        .clone()
                        .unwrap_or_else(|| adam_protocol::UserContent::text("")),
                    SessionSendOptions {
                        history,
                        delivery,
                        title,
                        turn_policy: body.turn_policy,
                        task_delivery_policy: body.task_delivery_policy,
                    },
                )
                .await
        }
        Some(responses) => {
            let options: SessionRespondOptions = delivery;
            session.respond(responses, options).await
        }
    };
    let result = match result {
        Ok(result) => result,
        Err(error) => {
            return Ok(failure(
                "Failed to send the session message.",
                &error,
                Some(&session_id),
                "session-message request failed",
            ));
        }
    };
    match result {
        SessionSendCommandResult::Accepted {
            session_id,
            delivery_id,
            receipt,
        } => Ok(accepted_response(
            &session_id,
            body.delivery_id.as_deref().or(delivery_id.as_deref()),
            receipt.as_ref(),
        )),
        SessionSendCommandResult::SessionNotActive { retryable } => {
            Ok(session_not_active(retryable == Some(true)))
        }
    }
}

async fn cancel_route(
    input: Arc<EveChannelInput>,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let modern = try_response!(delivery_profile(&request));
    let auth_result = try_response!(session_request_auth(&request, &input.auth).await?);
    let session_id = try_response!(require_session_id(&args.params));
    try_response!(
        require_session_owner(&input, &args, &session_id, &auth_result)
            .await
            .map_err(|response| if modern {
                delivery_rejection(response, "DELIVERY_NOT_AUTHORIZED")
            } else {
                response
            })
    );
    if modern {
        return Ok(delivery_control_route(
            "cancel",
            &request,
            (args.attach_session)(&session_id),
            auth_result,
        )
        .await);
    }
    let body = try_response!(parse_cancel_turn_body(&request));
    let result = match (args.attach_session)(&session_id)
        .cancel(CancelCommand {
            task_id: body.task_id,
            tasks: body.tasks,
            turn_id: body.turn_id,
        })
        .await
    {
        Ok(result) => result,
        Err(error) => {
            return Ok(failure(
                "Failed to cancel the turn.",
                &error,
                Some(&session_id),
                "cancel-turn request failed",
            ));
        }
    };
    let status = match &result {
        CancelTurnResult::Accepted { .. } => StatusCode::ACCEPTED,
        CancelTurnResult::NoActiveTurn => StatusCode::OK,
    };
    Ok(no_store(ChannelResponse::json(
        status,
        &CancelTurnResponse { result },
    )))
}

async fn compact_route(
    input: Arc<EveChannelInput>,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let modern = try_response!(delivery_profile(&request));
    let auth_result = try_response!(session_request_auth(&request, &input.auth).await?);
    let session_id = try_response!(require_session_id(&args.params));
    try_response!(
        require_session_owner(&input, &args, &session_id, &auth_result)
            .await
            .map_err(|response| if modern {
                delivery_rejection(response, "DELIVERY_NOT_AUTHORIZED")
            } else {
                response
            })
    );
    if modern {
        return Ok(delivery_control_route(
            "compact",
            &request,
            (args.attach_session)(&session_id),
            auth_result,
        )
        .await);
    }
    try_response!(parse_session_control_body(&request));
    let result = match (args.attach_session)(&session_id).compact().await {
        Ok(result) => result,
        Err(error) => {
            return Ok(failure(
                "Failed to compact the session.",
                &error,
                Some(&session_id),
                "session-compaction request failed",
            ));
        }
    };
    Ok(maintenance_response(CompactResponse { result }))
}

async fn clear_route(
    input: Arc<EveChannelInput>,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let modern = try_response!(delivery_profile(&request));
    let auth_result = try_response!(session_request_auth(&request, &input.auth).await?);
    let session_id = try_response!(require_session_id(&args.params));
    try_response!(
        require_session_owner(&input, &args, &session_id, &auth_result)
            .await
            .map_err(|response| if modern {
                delivery_rejection(response, "DELIVERY_NOT_AUTHORIZED")
            } else {
                response
            })
    );
    if modern {
        return Ok(delivery_control_route(
            "clear",
            &request,
            (args.attach_session)(&session_id),
            auth_result,
        )
        .await);
    }
    try_response!(parse_session_control_body(&request));
    let result = match (args.attach_session)(&session_id).clear().await {
        Ok(result) => result,
        Err(error) => {
            return Ok(failure(
                "Failed to clear the session context.",
                &error,
                Some(&session_id),
                "session-clear request failed",
            ));
        }
    };
    Ok(maintenance_response(ClearResponse { result }))
}

fn maintenance_response(response: adam_protocol::SessionMaintenanceResponse) -> ChannelResponse {
    let status = match &response.result {
        SessionMaintenanceResult::Accepted { .. } => StatusCode::ACCEPTED,
        SessionMaintenanceResult::NoActiveSession => StatusCode::OK,
    };
    no_store(ChannelResponse::json(status, &response))
}

async fn end_route(
    input: Arc<EveChannelInput>,
    request: ChannelRequest,
    args: RouteHandlerArgs,
    operation: &'static str,
) -> Result<ChannelResponse, BoxError> {
    let modern = try_response!(delivery_profile(&request));
    let auth_result = try_response!(session_request_auth(&request, &input.auth).await?);
    let session_id = try_response!(require_session_id(&args.params));
    try_response!(
        require_session_owner(&input, &args, &session_id, &auth_result)
            .await
            .map_err(|response| if modern {
                delivery_rejection(response, "DELIVERY_NOT_AUTHORIZED")
            } else {
                response
            })
    );
    if modern {
        return Ok(delivery_control_route(
            "end",
            &request,
            (args.attach_session)(&session_id),
            auth_result,
        )
        .await);
    }
    let reason = try_response!(parse_reset_body(&request));
    let result: ResetSessionResult = match (args.attach_session)(&session_id).end(reason).await {
        Ok(result) => result,
        Err(error) => {
            return Ok(failure(
                &format!("Failed to {operation} the session."),
                &error,
                Some(&session_id),
                &format!("session-{operation} request failed"),
            ));
        }
    };
    Ok(no_store(ChannelResponse::json(
        StatusCode::OK,
        &ResetResponse { result },
    )))
}

async fn stream_route(
    input: Arc<EveChannelInput>,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let modern = try_response!(delivery_profile(&request));
    let auth_result = try_response!(session_request_auth(&request, &input.auth).await?);
    let session_id = try_response!(require_session_id(&args.params));
    try_response!(
        require_session_owner_with_expired_metadata(&input, &args, &session_id, &auth_result, true)
            .await
    );
    let session = (args.attach_session)(&session_id);
    if modern {
        return Ok(create_delivery_stream_response(&request, &session).await);
    }
    Ok(create_session_stream_response(&request, &session).await)
}

async fn descendant_stream_route(
    input: Arc<EveChannelInput>,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let modern = try_response!(delivery_profile(&request));
    let auth_result = try_response!(session_request_auth(&request, &input.auth).await?);
    let session_id = try_response!(require_session_id(&args.params));
    try_response!(
        require_session_owner_with_expired_metadata(&input, &args, &session_id, &auth_result, true)
            .await
    );
    if !modern {
        return Ok(crate::descendant_stream::unavailable(
            "unsupported",
            StatusCode::UNPROCESSABLE_ENTITY,
        ));
    }
    let root = (args.attach_session)(&session_id);
    Ok(crate::descendant_stream::descendant_stream_response(request, args, root).await)
}

async fn subagent_stream_route(
    input: Arc<EveChannelInput>,
    request: ChannelRequest,
    args: RouteHandlerArgs,
) -> Result<ChannelResponse, BoxError> {
    let auth_result = try_response!(authenticate(&request, &input.auth).await?);
    let (Some(parent_session_id), Some(call_id), Some(child_session_id)) = (
        args.params.get("parentSessionId").filter(|v| !v.is_empty()),
        args.params.get("callId").filter(|v| !v.is_empty()),
        args.params.get("childSessionId").filter(|v| !v.is_empty()),
    ) else {
        return Ok(json_error(
            StatusCode::BAD_REQUEST,
            "Missing subagent stream coordinates.",
        ));
    };
    try_response!(require_session_owner(&input, &args, parent_session_id, &auth_result).await);
    let start_index = try_response!(parse_start_index(&request));
    let include_tail_index = parse_include_tail_index(&request);
    let child_stream_path =
        create_eve_subagent_stream_route_path(parent_session_id, call_id, child_session_id);

    let parent = (args.attach_session)(parent_session_id);
    let binding = match find_remote_subagent_binding(FindRemoteSubagentBindingInput {
        call_id,
        child_session_id,
        child_stream_path: &child_stream_path,
        parent_session_id,
        parent: &parent,
    })
    .await
    {
        Ok(Some(binding)) => binding,
        _ => {
            return Ok(json_error(
                StatusCode::NOT_FOUND,
                "Subagent stream not found.",
            ));
        }
    };
    let Some(remote) = binding.remote.as_ref() else {
        return Ok(json_error(
            StatusCode::NOT_FOUND,
            "Subagent stream not found.",
        ));
    };
    let Some(resolve_headers) = args.extensions.get::<RemoteAgentStreamHeadersResolver>() else {
        return Ok(json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Subagent stream proxy requires internal channel dispatch context.",
        ));
    };
    let headers = match resolve_headers
        .resolve(RemoteAgentStreamHeadersInput {
            parent_session_id: parent_session_id.clone(),
            call_id: call_id.clone(),
            child_session_id: child_session_id.clone(),
            name: binding.tool_name.clone(),
            resolver_id: remote.resolver_id.clone(),
            url: remote.url.clone(),
        })
        .await
    {
        Ok(headers) => headers,
        Err(_) => {
            return Ok(json_error(
                StatusCode::NOT_FOUND,
                "Subagent stream not found.",
            ));
        }
    };

    let base = format!("{}/", remote.url.trim_end_matches('/'));
    let relative = create_eve_session_stream_route_path(child_session_id);
    let mut upstream_url = url::Url::parse(&base)
        .and_then(|base| base.join(relative.trim_start_matches('/')))
        .map_err(|error| Box::new(error) as BoxError)?;
    {
        let mut query = upstream_url.query_pairs_mut();
        if let Some(start_index) = start_index {
            query.append_pair("startIndex", &start_index.to_string());
        }
        if let Some(control_version) = request.query(EVE_STREAM_CONTROL_VERSION_QUERY) {
            query.append_pair(EVE_STREAM_CONTROL_VERSION_QUERY, &control_version);
        }
        if include_tail_index {
            query.append_pair("includeTailIndex", "1");
        }
    }

    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut upstream_request = client.get(upstream_url).header("cache-control", "no-store");
    for (name, value) in &headers {
        upstream_request = upstream_request.header(name, value);
    }
    let upstream = upstream_request.send().await?;
    let status =
        StatusCode::from_u16(upstream.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut response_headers = http::HeaderMap::new();
    for name in [
        "cache-control",
        "content-type",
        "x-accel-buffering",
        EVE_SESSION_ID_HEADER,
        EVE_STREAM_FORMAT_HEADER,
        EVE_STREAM_TAIL_INDEX_HEADER,
        EVE_STREAM_VERSION_HEADER,
    ] {
        if let Some(value) = upstream.headers().get(name)
            && let Ok(value) = http::HeaderValue::from_bytes(value.as_bytes())
        {
            response_headers.insert(http::HeaderName::from_static(name), value);
        }
    }
    let abort = request.abort.clone();
    let body = upstream
        .bytes_stream()
        .map(|chunk| chunk.map_err(|error| Box::new(error) as BoxError))
        .take_until(async move { abort.cancelled().await });
    let mut response = ChannelResponse::stream(status, Box::pin(body));
    response.headers = response_headers;
    Ok(response)
}

#[cfg(test)]
mod final_upload_policy_tests {
    use super::*;
    use adam_channel::upload_policy::AllowedMediaTypes;

    #[tokio::test]
    async fn final_upload_policy_and_eve_fetch_file_reach_the_live_native_adapter() {
        let default = eve_channel(EveChannelInput::new(Vec::new()));
        assert_eq!(default.adapter.kind, "http");
        assert!(default.adapter.upload_policy.is_none());
        let input = EveChannelInput::new(Vec::new())
            .upload_policy(UploadPolicyInput::Partial {
                max_bytes: Some(4),
                allowed_media_types: Some(AllowedMediaTypes::List(vec!["image/*".into()])),
            })
            .fetch_file(|url, _| async move {
                assert_eq!(url, "https://files.example/owned");
                Ok(Some(b"final bytes".to_vec().into()))
            });
        let channel = eve_channel(input);
        assert_eq!(channel.adapter.kind, "defineChannel");
        assert!(channel.adapter.carries_behavior());
        let policy = channel.adapter.upload_policy.as_ref().unwrap();
        assert_eq!(
            policy,
            &merge_upload_policy(
                UploadPolicyInput::Partial {
                    max_bytes: Some(4),
                    allowed_media_types: Some(AllowedMediaTypes::List(vec!["image/*".into()])),
                },
                None
            )
            .unwrap()
        );
        let resolved =
            channel.adapter.fetch_file().unwrap()("https://files.example/owned".into(), None)
                .await
                .unwrap()
                .unwrap();
        assert_eq!(&resolved.bytes[..], b"final bytes");
        assert!(
            adam_channel::upload_policy::evaluate_file_bytes(
                &resolved.bytes,
                "image/png",
                None,
                policy
            )
            .is_some()
        );
    }
}
