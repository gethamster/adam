//! Request parsing and the session stream response (`eve-channel/request.ts`).

use std::collections::BTreeMap;
use std::time::Duration;

use adam_channel::http::{ChannelRequest, ChannelResponse, json_error};
use adam_channel::session::Session;
use adam_channel::session_callback::{SessionCallbackParseResult, parse_session_callback};
use adam_channel::upload_policy::{
    UploadPolicy, UploadPolicyViolation, collect_upload_policy_violations,
    format_upload_policy_violation,
};
use adam_protocol::attachments::has_internal_ref_scheme;
use adam_protocol::{
    ActivityObserverConfig, EVE_MESSAGE_STREAM_CONTENT_TYPE, EVE_MESSAGE_STREAM_FORMAT,
    EVE_MESSAGE_STREAM_VERSION, EVE_SESSION_ID_HEADER, EVE_STREAM_CONTROL_VERSION,
    EVE_STREAM_CONTROL_VERSION_QUERY, EVE_STREAM_FORMAT_HEADER, EVE_STREAM_LEASE_ENDED_CONTROL,
    EVE_STREAM_TAIL_INDEX_HEADER, EVE_STREAM_VERSION_HEADER, FileData, GetEventStreamOptions,
    InputResponse, JsonObject, JsonValue, RunMode, SessionAuthContext, SessionCallback,
    SessionCapabilities, StreamEvent, TaskDeliveryPolicy, TurnPolicy, UserContent, UserContentPart,
    is_input_response,
};
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use http::StatusCode;
use sha2::{Digest, Sha256};

use crate::BoxError;
use crate::activity_observer_request::{
    parse_activity_observer_field, validate_activity_observer_binding,
};
use crate::create_request::{
    MessageFreeCreateInput, ParsedCreateBody, validate_message_free_create,
};
use crate::host_context::{
    neutralize_host_context_prefix, neutralize_input_responses, parse_durable_context_field,
};

const SESSION_STREAM_HEARTBEAT: Duration = Duration::from_secs(10);
const SESSION_STREAM_LEASE: Duration = Duration::from_secs(60);

/// Replay-stable identity for one authenticated create operation (`eve:op:<32 hex>`).
pub fn derive_operation_continuation_token(
    auth: &SessionAuthContext,
    operation_id: &str,
) -> String {
    let identity = if auth.authenticator == "studio-service" {
        serde_json::to_string(&serde_json::json!([
            "eve:create-session:v2",
            adam_channel::invocation::invocation_owner_key(Some(auth)),
            operation_id,
        ]))
    } else {
        serde_json::to_string(&serde_json::json!([
            "eve:create-session:v1",
            auth.authenticator,
            auth.issuer,
            auth.principal_type,
            auth.principal_id,
            operation_id,
        ]))
    }
    .expect("serializable identity");
    let digest = Sha256::digest(identity.as_bytes());
    format!("eve:op:{}", &hex::encode(digest)[..32])
}

fn bad_request(message: &str) -> ChannelResponse {
    json_error(StatusCode::BAD_REQUEST, message)
}

/// Declared versioned remote creates cannot fall through to the unversioned native receiver.
/// Refuse before authored hooks or admission; no supported receiver version is advertised.
pub(crate) fn validate_native_remote_create_contract(
    payload: &JsonObject,
) -> Result<(), ChannelResponse> {
    if !payload.contains_key("callback") {
        return Ok(());
    }
    let Some(callback) = parse_callback_field(payload.get("callback"))? else {
        return Ok(());
    };
    let marked = url::Url::parse(&callback.url)
        .ok()
        .is_some_and(|url| url.query_pairs().any(|(key, _)| key == "eveRemoteProtocol"));
    match payload.get("protocolVersion") {
        None if !marked => return Ok(()),
        Some(version) if !version.is_number() => {
            return Err(bad_request("Expected 'protocolVersion' to be a number."));
        }
        _ => {}
    }
    Err(ChannelResponse::json(
        StatusCode::CONFLICT,
        &serde_json::json!({
            "ok":false,"code":"REMOTE_AGENT_PROTOCOL_MISMATCH",
            "error":"This deployment cannot accept the requested remote-agent protocol."
        }),
    ))
}

/// Parses `POST /eve/v1/session` bodies.
pub fn parse_create_body(payload: &JsonObject) -> Result<ParsedCreateBody, ChannelResponse> {
    if payload.contains_key("inputResponses") {
        return Err(bad_request(
            "'inputResponses' is only accepted for an existing session.",
        ));
    }
    let message = parse_message_field(payload.get("message"))?;
    let context = parse_client_context_field(payload.get("clientContext"))?;
    let durable_context = parse_durable_context_field(payload.get("context"))?;
    let callback = parse_callback_field(payload.get("callback"))?;
    let capabilities = parse_capabilities_field(payload.get("capabilities"))?;
    let activity_observer = parse_activity_observer_field(payload.get("activityObserver"))?;
    if let Some(observer) = &activity_observer
        && let Some(rejection) = validate_activity_observer_binding(observer, callback.as_ref())
    {
        return Err(rejection);
    }
    let mode = parse_mode_field(payload.get("mode"))?;
    let task_delivery_policy =
        parse_task_delivery_policy_field(payload.get("taskDeliveryPolicy"), message.as_ref())?;
    let output_schema = parse_output_schema_field(payload.get("outputSchema"))?;
    let activity_observer = activity_observer.map(|observer| observer.config);
    if let Some(rejection) = validate_message_free_create(MessageFreeCreateInput {
        activity_observer: activity_observer.as_ref(),
        callback: callback.as_ref(),
        has_client_context: payload.contains_key("clientContext"),
        has_durable_context: payload.get("context").is_some_and(|value| !value.is_null()),
        has_message_field: payload.contains_key("message"),
        message: message.as_ref(),
        mode,
        output_schema: output_schema.as_ref(),
    }) {
        return Err(rejection);
    }
    let operation_id = match payload.get("operationId") {
        None => None,
        Some(JsonValue::String(id)) if !id.is_empty() => Some(id.clone()),
        Some(_) => {
            return Err(bad_request(
                "Expected 'operationId' to be a non-empty string.",
            ));
        }
    };
    Ok(ParsedCreateBody {
        task_delivery_policy,
        activity_observer,
        callback,
        capabilities,
        message,
        mode,
        context,
        durable_context,
        operation_id,
        output_schema,
    })
}

/// Parsed `POST /eve/v1/session/:sessionId` body.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ParsedSessionMessageBody {
    pub delivery_id: Option<String>,
    pub activity_observer: Option<ActivityObserverConfig>,
    pub callback: Option<SessionCallback>,
    pub message: Option<UserContent>,
    pub input_responses: Option<Vec<InputResponse>>,
    /// Turn-scoped `clientContext` messages (already prefixed).
    pub context: Option<Vec<String>>,
    /// Durable `context` entries, appended after the `on_message` hook's context.
    pub durable_context: Option<Vec<String>>,
    pub output_schema: Option<JsonObject>,
    pub turn_policy: Option<TurnPolicy>,
    pub task_delivery_policy: Option<TaskDeliveryPolicy>,
}

/// Parses follow-up message bodies: exactly one of `message` / `inputResponses`.
pub fn parse_session_message_body(
    payload: &JsonObject,
) -> Result<ParsedSessionMessageBody, ChannelResponse> {
    reject_session_continuation_token(payload)?;
    let message = parse_message_field(payload.get("message"))?;
    let callback = parse_callback_field(payload.get("callback"))?;
    let activity_observer = parse_activity_observer_field(payload.get("activityObserver"))?;
    if let Some(observer) = &activity_observer
        && let Some(rejection) = validate_activity_observer_binding(observer, callback.as_ref())
    {
        return Err(rejection);
    }
    let input_responses = parse_input_responses_field(payload.get("inputResponses"))?;
    let context = parse_client_context_field(payload.get("clientContext"))?;
    let durable_context = parse_durable_context_field(payload.get("context"))?;
    let task_delivery_policy =
        parse_task_delivery_policy_field(payload.get("taskDeliveryPolicy"), message.as_ref())?;
    let output_schema = parse_output_schema_field(payload.get("outputSchema"))?;
    let turn_policy = parse_turn_policy_field(payload.get("turnPolicy"))?;
    if message.is_none() && input_responses.is_none() {
        return Err(bad_request(
            "Expected a non-empty 'message' or a non-empty 'inputResponses' array.",
        ));
    }
    if message.is_some() && input_responses.is_some() {
        return Err(bad_request(
            "'message' and 'inputResponses' are mutually exclusive.",
        ));
    }
    let delivery_id = match payload.get("deliveryId") {
        None => None,
        Some(JsonValue::String(v)) if !v.is_empty() && v.len() <= 128 => Some(v.clone()),
        _ => return Err(bad_request("Expected a bounded nonempty deliveryId.")),
    };
    Ok(ParsedSessionMessageBody {
        delivery_id,
        activity_observer: activity_observer.map(|observer| observer.config),
        callback,
        message,
        input_responses,
        context,
        durable_context,
        output_schema,
        turn_policy,
        task_delivery_policy,
    })
}

/// Parsed `POST .../cancel` body.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParsedCancelTurnBody {
    pub task_id: Option<String>,
    pub tasks: Option<bool>,
    pub turn_id: Option<String>,
}

pub fn parse_cancel_turn_body(
    request: &ChannelRequest,
) -> Result<ParsedCancelTurnBody, ChannelResponse> {
    let payload = parse_optional_json_request(request)?;
    reject_session_continuation_token(&payload)?;
    let turn_id = match payload.get("turnId") {
        None => None,
        Some(JsonValue::String(id)) if !id.is_empty() => Some(id.clone()),
        Some(_) => return Err(bad_request("Expected 'turnId' to be a non-empty string.")),
    };
    let tasks = match payload.get("tasks") {
        None => None,
        Some(JsonValue::Bool(tasks)) => Some(*tasks),
        Some(_) => return Err(bad_request("Expected 'tasks' to be a boolean.")),
    };
    let task_id = match payload.get("taskId") {
        None => None,
        Some(JsonValue::String(id)) if !id.is_empty() => Some(id.clone()),
        Some(_) => return Err(bad_request("Expected 'taskId' to be a non-empty string.")),
    };
    Ok(ParsedCancelTurnBody {
        task_id,
        tasks,
        turn_id,
    })
}

/// Parses a required JSON object body.
pub fn parse_json_request(request: &ChannelRequest) -> Result<JsonObject, ChannelResponse> {
    let Ok(payload) = serde_json::from_slice::<JsonValue>(&request.body) else {
        return Err(bad_request("Invalid JSON body."));
    };
    match payload {
        JsonValue::Object(object) => Ok(object),
        _ => Err(bad_request("Expected a JSON object.")),
    }
}

/// Parses `POST .../end` and compatibility `POST .../reset` bodies.
pub fn parse_reset_body(request: &ChannelRequest) -> Result<Option<String>, ChannelResponse> {
    let payload = parse_optional_json_request(request)?;
    reject_session_continuation_token(&payload)?;
    if let Some(field) = payload.keys().find(|field| field.as_str() != "reason") {
        return Err(bad_request(&format!(
            "Unexpected session-end field '{field}'. Expected only 'reason'."
        )));
    }
    match payload.get("reason") {
        None => Ok(None),
        Some(JsonValue::String(reason)) if !reason.is_empty() => Ok(Some(reason.clone())),
        Some(_) => Err(bad_request("Expected 'reason' to be a non-empty string.")),
    }
}

/// Parses `compact` / `clear` bodies (optional, must not carry a continuation token).
pub fn parse_session_control_body(request: &ChannelRequest) -> Result<JsonObject, ChannelResponse> {
    let payload = parse_optional_json_request(request)?;
    reject_session_continuation_token(&payload)?;
    Ok(payload)
}

/// Parses an optional JSON object body: blank bodies are `{}`.
pub fn parse_optional_json_request(
    request: &ChannelRequest,
) -> Result<JsonObject, ChannelResponse> {
    let Ok(text) = std::str::from_utf8(&request.body) else {
        return Err(bad_request("Unreadable request body."));
    };
    if text.trim().is_empty() {
        return Ok(JsonObject::new());
    }
    let Ok(payload) = serde_json::from_str::<JsonValue>(text) else {
        return Err(bad_request("Invalid JSON body."));
    };
    match payload {
        JsonValue::Object(object) => Ok(object),
        _ => Err(bad_request("Expected a JSON object.")),
    }
}

/// Session-ID routes never accept a continuation token.
pub fn reject_session_continuation_token(payload: &JsonObject) -> Result<(), ChannelResponse> {
    if payload.contains_key("continuationToken") {
        return Err(bad_request(
            "Session-ID routes do not accept 'continuationToken'.",
        ));
    }
    Ok(())
}

pub fn require_session_id(params: &BTreeMap<String, String>) -> Result<String, ChannelResponse> {
    match params.get("sessionId") {
        Some(id) if !id.is_empty() => Ok(id.clone()),
        _ => Err(bad_request("Missing session id.")),
    }
}

/// Builds the NDJSON session stream response, honoring `startIndex`, `includeTailIndex` and the
/// leased stream control version.
pub async fn create_session_stream_response(
    request: &ChannelRequest,
    session: &Session,
) -> ChannelResponse {
    let start_index = match parse_start_index(request) {
        Ok(index) => index,
        Err(response) => return response,
    };
    let include_tail_index = parse_include_tail_index(request);
    let tail_index = if include_tail_index {
        match session.get_stream_tail_index().await {
            Ok(tail) => Some(tail),
            Err(error) => return session_history_error_response(error.as_ref()),
        }
    } else {
        None
    };
    let events = match session
        .get_event_stream(GetEventStreamOptions { start_index })
        .await
    {
        Ok(events) => events,
        Err(error) => return session_history_error_response(error.as_ref()),
    };
    let leased = request.query(EVE_STREAM_CONTROL_VERSION_QUERY).as_deref()
        == Some(EVE_STREAM_CONTROL_VERSION);
    let mut response = ChannelResponse::stream(
        StatusCode::OK,
        serialize_as_ndjson(
            events,
            request.abort.clone(),
            stream_event_limit(start_index, tail_index),
            leased,
        ),
    )
    .with_header("cache-control", "no-store, no-transform")
    .with_header("content-type", EVE_MESSAGE_STREAM_CONTENT_TYPE)
    .with_header("x-accel-buffering", "no")
    .with_header(EVE_SESSION_ID_HEADER, &session.id)
    .with_header(EVE_STREAM_FORMAT_HEADER, EVE_MESSAGE_STREAM_FORMAT)
    .with_header(EVE_STREAM_VERSION_HEADER, EVE_MESSAGE_STREAM_VERSION);
    if let Some(tail_index) = tail_index {
        response = response.with_header(EVE_STREAM_TAIL_INDEX_HEADER, &tail_index.to_string());
    }
    response
}

/// Only native errors carry expiry control; text and serialized error names are ordinary data.
pub(crate) fn session_history_error_response(
    error: &(dyn std::error::Error + 'static),
) -> ChannelResponse {
    let mut cause = Some(error);
    for _ in 0..16 {
        let Some(error) = cause else { break };
        if let Some(error) = error.downcast_ref::<adam_workflow::WorldError>() {
            let response = match error {
                adam_workflow::WorldError::RunExpired(_)
                | adam_workflow::WorldError::StreamExpired { .. } => ChannelResponse::json(
                    StatusCode::GONE,
                    &serde_json::json!({"ok":false,"code":"session_expired","error":"Session history is no longer available."}),
                ),
                adam_workflow::WorldError::RunNotFound(_) => {
                    json_error(StatusCode::NOT_FOUND, "Session not found.")
                }
                _ => json_error(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "Session stream unavailable.",
                ),
            };
            return response.with_header("cache-control", "no-store");
        }
        cause = error.source();
    }
    json_error(
        StatusCode::SERVICE_UNAVAILABLE,
        "Session stream unavailable.",
    )
    .with_header("cache-control", "no-store")
}

fn parse_output_schema_field(
    value: Option<&JsonValue>,
) -> Result<Option<JsonObject>, ChannelResponse> {
    match value {
        None => Ok(None),
        Some(JsonValue::Object(object)) => Ok(Some(object.clone())),
        Some(_) => Err(bad_request(
            "Expected 'outputSchema' to be a JSON-serializable object.",
        )),
    }
}

fn parse_callback_field(
    value: Option<&JsonValue>,
) -> Result<Option<SessionCallback>, ChannelResponse> {
    let Some(value) = value else {
        return Ok(None);
    };
    match parse_session_callback(value) {
        SessionCallbackParseResult::Ok(callback) => Ok(Some(callback)),
        SessionCallbackParseResult::Err { message } => Err(bad_request(&message)),
    }
}

fn parse_capabilities_field(
    value: Option<&JsonValue>,
) -> Result<Option<SessionCapabilities>, ChannelResponse> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(object) = value.as_object() else {
        return Err(bad_request("Expected 'capabilities' to be an object."));
    };
    let request_input = object.get("requestInput");
    if object.keys().any(|key| key != "requestInput")
        || request_input.is_some_and(|value| !value.is_boolean())
    {
        return Err(bad_request(
            "Expected 'capabilities.requestInput' to be a boolean when provided.",
        ));
    }
    Ok(Some(SessionCapabilities {
        request_input: request_input.and_then(JsonValue::as_bool),
    }))
}

fn parse_mode_field(value: Option<&JsonValue>) -> Result<Option<RunMode>, ChannelResponse> {
    match value.and_then(JsonValue::as_str) {
        None if value.is_none() => Ok(None),
        Some("conversation") => Ok(Some(RunMode::Conversation)),
        Some("task") => Ok(Some(RunMode::Task)),
        _ => Err(bad_request(
            "Expected 'mode' to be either 'conversation' or 'task'.",
        )),
    }
}

/// `parseTaskDeliveryPolicyField`: the policy rides a message send only.
fn parse_task_delivery_policy_field(
    value: Option<&JsonValue>,
    message: Option<&UserContent>,
) -> Result<Option<TaskDeliveryPolicy>, ChannelResponse> {
    let policy = match value {
        None => return Ok(None),
        Some(value) => match value.as_str() {
            Some("auto") => TaskDeliveryPolicy::Auto,
            Some("cohort") => TaskDeliveryPolicy::Cohort,
            _ => {
                return Err(bad_request(
                    "Expected 'taskDeliveryPolicy' to be either 'auto' or 'cohort'.",
                ));
            }
        },
    };
    if message.is_none() {
        return Err(bad_request(
            "'taskDeliveryPolicy' requires a non-empty 'message'.",
        ));
    }
    Ok(Some(policy))
}

fn parse_turn_policy_field(
    value: Option<&JsonValue>,
) -> Result<Option<TurnPolicy>, ChannelResponse> {
    match value.and_then(JsonValue::as_str) {
        None if value.is_none() => Ok(None),
        Some("queue") => Ok(Some(TurnPolicy::Queue)),
        Some("steer") => Ok(Some(TurnPolicy::Steer)),
        _ => Err(bad_request(
            "Expected 'turnPolicy' to be either 'queue' or 'steer'.",
        )),
    }
}

/// Parses the user's `message`, neutralising the reserved host-context tag in its text.
fn parse_message_field(value: Option<&JsonValue>) -> Result<Option<UserContent>, ChannelResponse> {
    Ok(parse_raw_message_field(value)?.map(neutralize_host_context_prefix))
}

fn parse_raw_message_field(
    value: Option<&JsonValue>,
) -> Result<Option<UserContent>, ChannelResponse> {
    match value {
        None => Ok(None),
        Some(JsonValue::String(text)) => {
            Ok((!text.is_empty()).then(|| UserContent::Text(text.clone())))
        }
        Some(JsonValue::Array(items)) => {
            if items.is_empty() {
                return Ok(None);
            }
            let mut parts = Vec::with_capacity(items.len());
            for raw in items {
                parts.push(parse_message_part(raw)?);
            }
            Ok(Some(UserContent::Parts(parts)))
        }
        Some(_) => Err(bad_request(
            "Expected 'message' to be a string or an array of text/file parts.",
        )),
    }
}

fn parse_message_part(raw: &JsonValue) -> Result<UserContentPart, ChannelResponse> {
    let Some(part) = raw.as_object() else {
        return Err(bad_request("Expected each message part to be an object."));
    };
    match part.get("type").and_then(JsonValue::as_str) {
        Some("text") => match part.get("text").and_then(JsonValue::as_str) {
            Some(text) if !text.is_empty() => Ok(UserContentPart::Text {
                text: text.to_string(),
                provider_options: None,
            }),
            _ => Err(bad_request("Text parts require a non-empty 'text' string.")),
        },
        Some("file") => {
            let Some(media_type) = part
                .get("mediaType")
                .and_then(JsonValue::as_str)
                .filter(|value| !value.is_empty())
            else {
                return Err(bad_request(
                    "File parts require a non-empty 'mediaType' string.",
                ));
            };
            let Some(data) = part.get("data").and_then(JsonValue::as_str) else {
                return Err(bad_request(
                    "File parts require a 'data' string (base64, data URL, or URL).",
                ));
            };
            // Callers must never supply framework-internal refs: the staging pipeline trusts the
            // scheme and would reconstitute the string into a privileged sandbox read.
            if has_internal_ref_scheme(data) {
                return Err(bad_request(
                    "File part 'data' must not use a framework-internal ref scheme.",
                ));
            }
            Ok(UserContentPart::File {
                data: FileData::Text(data.to_string()),
                filename: part
                    .get("filename")
                    .and_then(JsonValue::as_str)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string),
                media_type: media_type.to_string(),
                provider_options: None,
            })
        }
        other => Err(bad_request(&format!(
            "Unsupported message part type \"{}\". Use 'text' or 'file'.",
            match other {
                Some(value) => value.to_string(),
                None => part
                    .get("type")
                    .map(json_display)
                    .unwrap_or_else(|| "undefined".to_string()),
            }
        ))),
    }
}

fn json_display(value: &JsonValue) -> String {
    match value {
        JsonValue::String(s) => s.clone(),
        JsonValue::Null => "null".into(),
        JsonValue::Object(_) => "[object Object]".into(),
        JsonValue::Array(items) => items.iter().map(json_display).collect::<Vec<_>>().join(","),
        other => other.to_string(),
    }
}

/// Rejects a message whose file parts violate the upload policy: 413 (too large) or 415 (bad
/// type), with every violation listed.
pub fn check_upload_policy(
    message: Option<&UserContent>,
    policy: &UploadPolicy,
) -> Option<ChannelResponse> {
    let message = message?;
    let violations = collect_upload_policy_violations(message, policy);
    let first = violations.first()?;
    let status = match first {
        UploadPolicyViolation::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
        UploadPolicyViolation::DisallowedMediaType { .. } => StatusCode::UNSUPPORTED_MEDIA_TYPE,
    };
    let rendered: Vec<JsonValue> = violations
        .iter()
        .map(|violation| match violation {
            UploadPolicyViolation::TooLarge {
                media_type,
                filename,
                byte_length,
                limit,
            } => serde_json::json!({
                "byteLength": byte_length,
                "filename": filename,
                "kind": "too-large",
                "limit": limit,
                "mediaType": media_type,
            }),
            UploadPolicyViolation::DisallowedMediaType {
                media_type,
                filename,
                allowed_media_types,
            } => serde_json::json!({
                "allowedMediaTypes": allowed_media_types,
                "filename": filename,
                "kind": "disallowed-media-type",
                "mediaType": media_type,
            }),
        })
        .map(strip_null_filename)
        .collect();
    Some(ChannelResponse::json(
        status,
        &serde_json::json!({
            "error": format_upload_policy_violation(first),
            "ok": false,
            "violations": rendered,
        }),
    ))
}

fn strip_null_filename(mut value: JsonValue) -> JsonValue {
    if let JsonValue::Object(object) = &mut value
        && object.get("filename").is_some_and(JsonValue::is_null)
    {
        object.remove("filename");
    }
    value
}

fn parse_input_responses_field(
    value: Option<&JsonValue>,
) -> Result<Option<Vec<InputResponse>>, ChannelResponse> {
    let Some(value) = value else {
        return Ok(None);
    };
    let Some(items) = value.as_array().filter(|items| !items.is_empty()) else {
        return Err(bad_request(
            "Expected 'inputResponses' to be a non-empty array.",
        ));
    };
    if !items.iter().all(is_input_response) {
        return Err(bad_request(
            "Expected every 'inputResponses' entry to match the HITL response schema.",
        ));
    }
    let responses = items
        .iter()
        .map(|item| serde_json::from_value::<InputResponse>(item.clone()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| {
            bad_request("Expected every 'inputResponses' entry to match the HITL response schema.")
        })?;
    Ok(Some(neutralize_input_responses(responses)))
}

const CLIENT_CONTEXT_PREFIX: &str = "Client context:\n";

fn parse_client_context_field(
    value: Option<&JsonValue>,
) -> Result<Option<Vec<String>>, ChannelResponse> {
    match value {
        None => Ok(None),
        Some(JsonValue::String(text)) => {
            Ok((!text.is_empty()).then(|| vec![to_client_context_message(text)]))
        }
        Some(JsonValue::Array(items)) => {
            if items.is_empty() {
                return Ok(None);
            }
            let mut messages = Vec::with_capacity(items.len());
            for item in items {
                match item.as_str() {
                    Some(text) if !text.is_empty() => {
                        messages.push(to_client_context_message(text))
                    }
                    _ => {
                        return Err(bad_request(
                            "Expected 'clientContext' array entries to be non-empty strings.",
                        ));
                    }
                }
            }
            Ok(Some(messages))
        }
        Some(JsonValue::Object(object)) => Ok(Some(vec![to_client_context_message(
            &serde_json::to_string(object).expect("serializable"),
        )])),
        Some(_) => Err(bad_request(
            "Expected 'clientContext' to be a string, string array, or JSON object.",
        )),
    }
}

fn to_client_context_message(content: &str) -> String {
    format!("{CLIENT_CONTEXT_PREFIX}{content}")
}

pub fn parse_include_tail_index(request: &ChannelRequest) -> bool {
    matches!(
        request.query("includeTailIndex").as_deref(),
        Some("1") | Some("true")
    )
}

/// Parses `startIndex`: an integer, negative values read from the tail.
pub fn parse_start_index(request: &ChannelRequest) -> Result<Option<i64>, ChannelResponse> {
    let Some(raw) = request.query("startIndex") else {
        return Ok(None);
    };
    let digits = raw.strip_prefix('-').unwrap_or(&raw);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad_request("Expected startIndex to be an integer."));
    }
    match raw.parse::<i64>() {
        Ok(value) if value.abs() <= 9_007_199_254_740_991 => Ok(Some(value)),
        _ => Err(bad_request("Expected startIndex to be an integer.")),
    }
}

/// Number of events to emit before closing when the read is bounded at the observed tail.
pub fn stream_event_limit(start_index: Option<i64>, tail_index: Option<i64>) -> Option<u64> {
    let tail_index = tail_index?;
    let resolved_start = match start_index {
        None => 0,
        Some(index) if index < 0 => (tail_index + 1 + index).max(0),
        Some(index) => index,
    };
    Some((tail_index - resolved_start + 1).max(0) as u64)
}

/// Serializes events as NDJSON: a leading blank line, one JSON line per event, and, in leased
/// mode, a blank-line heartbeat every 10 seconds plus a hard 60-second lease that ends with the
/// `stream.lease-ended` control line.
pub fn serialize_as_ndjson(
    mut events: BoxStream<'static, Result<StreamEvent, BoxError>>,
    abort: adam_definitions::CancelToken,
    event_limit: Option<u64>,
    leased: bool,
) -> BoxStream<'static, Result<Bytes, BoxError>> {
    Box::pin(async_stream::stream! {
        yield Ok(Bytes::from_static(b"\n"));
        if event_limit == Some(0) {
            return;
        }
        let lease_deadline = leased.then(|| tokio::time::Instant::now() + SESSION_STREAM_LEASE);
        let mut event_count: u64 = 0;
        loop {
            let heartbeat = async {
                if leased {
                    tokio::time::sleep(SESSION_STREAM_HEARTBEAT).await;
                } else {
                    futures::future::pending::<()>().await;
                }
            };
            let lease = async {
                match lease_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => futures::future::pending::<()>().await,
                }
            };
            tokio::select! {
                biased;
                _ = abort.cancelled() => return,
                _ = lease => {
                    let mut line = serde_json::to_vec(&EVE_STREAM_LEASE_ENDED_CONTROL).expect("serializable control");
                    line.push(b'\n');
                    yield Ok(Bytes::from(line));
                    return;
                }
                next = events.next() => match next {
                    Some(Ok(event)) => {
                        let mut line = serde_json::to_vec(&event).expect("serializable event");
                        line.push(b'\n');
                        yield Ok(Bytes::from(line));
                        event_count += 1;
                        if Some(event_count) == event_limit {
                            return;
                        }
                    }
                    Some(Err(_)) | None => return,
                },
                _ = heartbeat => {
                    yield Ok(Bytes::from_static(b"\n"));
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use adam_protocol::AuthAttributes;
    use http::Method;
    use serde_json::json;

    #[test]
    fn session_history_failures_use_native_types_and_never_error_text_as_control() {
        use adam_workflow::WorldError;
        #[derive(Debug, thiserror::Error)]
        #[error("wrapped native history error")]
        struct Wrapped {
            #[source]
            source: WorldError,
        }
        let cases: Vec<(BoxError, StatusCode)> = vec![
            (
                Box::new(WorldError::RunExpired("private-request".into())),
                StatusCode::GONE,
            ),
            (
                Box::new(WorldError::StreamExpired {
                    run_id: "private-request".into(),
                    name: "private-name".into(),
                }),
                StatusCode::GONE,
            ),
            (
                Box::new(WorldError::RunNotFound("private-request".into())),
                StatusCode::NOT_FOUND,
            ),
            (
                Box::new(WorldError::Storage("private-request".into())),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                "RunExpired session_expired private-request".into(),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                Box::new(Wrapped {
                    source: WorldError::RunExpired("private-request".into()),
                }),
                StatusCode::GONE,
            ),
        ];
        for (error, expected) in cases {
            let response = session_history_error_response(error.as_ref());
            assert_eq!(response.status, expected);
            assert_eq!(response.header("cache-control"), Some("no-store"));
            let body = response.body_json::<JsonValue>().unwrap();
            assert!(
                !body.to_string().contains("private-request")
                    && !body.to_string().contains("private-name")
            );
            assert_eq!(
                body.get("code").and_then(JsonValue::as_str),
                (expected == StatusCode::GONE).then_some("session_expired")
            );
        }
    }

    fn auth() -> SessionAuthContext {
        SessionAuthContext {
            attributes: AuthAttributes::new(),
            authenticator: "jwt-hmac".into(),
            issuer: Some("https://issuer".into()),
            principal_id: "svc".into(),
            principal_type: "service".into(),
            subject: None,
        }
    }

    fn body(value: JsonValue) -> JsonObject {
        value.as_object().cloned().unwrap()
    }

    fn error_of(response: ChannelResponse) -> (StatusCode, String) {
        let status = response.status;
        let message = response.body_json::<JsonValue>().unwrap()["error"]
            .as_str()
            .unwrap()
            .to_string();
        (status, message)
    }

    #[test]
    fn operation_tokens_are_stable_and_opaque() {
        let a = derive_operation_continuation_token(&auth(), "op-1");
        let b = derive_operation_continuation_token(&auth(), "op-1");
        let c = derive_operation_continuation_token(&auth(), "op-2");
        assert_eq!(a, b);
        assert_ne!(a, c);
        assert!(a.starts_with("eve:op:"));
        assert_eq!(a.len(), "eve:op:".len() + 32);
        // Known digest of ["eve:create-session:v1","jwt-hmac","https://issuer","service","svc","op-1"].
        let expected = &hex::encode(Sha256::digest(
            br#"["eve:create-session:v1","jwt-hmac","https://issuer","service","svc","op-1"]"#,
        ))[..32];
        assert_eq!(a, format!("eve:op:{expected}"));
    }

    /// eve `eve-channel/request.test.ts`: "accepts a conversation session without a message",
    /// "rejects an explicitly empty message", "rejects turn-only fields without a message", and
    /// "requires a message for task mode".
    #[test]
    fn parses_create_bodies() {
        let parsed = parse_create_body(&body(json!({
            "message": "hi",
            "clientContext": { "page": "/x" },
            "mode": "task",
            "operationId": "op",
            "capabilities": { "requestInput": false },
        })))
        .unwrap();
        assert_eq!(parsed.message, Some(UserContent::text("hi")));
        assert_eq!(
            parsed.context,
            Some(vec!["Client context:\n{\"page\":\"/x\"}".to_string()])
        );
        assert_eq!(parsed.mode, Some(RunMode::Task));
        assert_eq!(parsed.operation_id.as_deref(), Some("op"));
        assert_eq!(parsed.capabilities.unwrap().request_input, Some(false));

        assert_eq!(
            parse_create_body(&body(json!({}))).unwrap(),
            ParsedCreateBody::default()
        );

        let cases = [
            (
                json!({ "inputResponses": [] }),
                "'inputResponses' is only accepted for an existing session.",
            ),
            (
                json!({ "message": "" }),
                "Expected 'message' to be non-empty when provided.",
            ),
            (
                json!({ "mode": "task" }),
                "Task sessions require a non-empty 'message'.",
            ),
            (
                json!({ "clientContext": "x" }),
                "Creating a session without a message does not accept 'clientContext', 'callback', 'activityObserver', or 'outputSchema'.",
            ),
            (
                json!({ "message": "hi", "mode": "other" }),
                "Expected 'mode' to be either 'conversation' or 'task'.",
            ),
            (
                json!({ "message": "hi", "operationId": "" }),
                "Expected 'operationId' to be a non-empty string.",
            ),
            (
                json!({ "message": "hi", "capabilities": { "other": true } }),
                "Expected 'capabilities.requestInput' to be a boolean when provided.",
            ),
            (
                json!({ "message": [{ "type": "file", "mediaType": "image/png", "data": "eve-sandbox:/x" }] }),
                "File part 'data' must not use a framework-internal ref scheme.",
            ),
            (
                json!({ "message": [{ "type": "image" }] }),
                "Unsupported message part type \"image\". Use 'text' or 'file'.",
            ),
            (
                json!({ "message": [{ "type": "text", "text": "" }] }),
                "Text parts require a non-empty 'text' string.",
            ),
            (
                json!({ "message": "hi", "outputSchema": 3 }),
                "Expected 'outputSchema' to be a JSON-serializable object.",
            ),
        ];
        for (value, expected) in cases {
            let (status, message) = error_of(parse_create_body(&body(value)).unwrap_err());
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(message, expected);
        }
    }

    #[test]
    fn parses_session_message_bodies() {
        let parsed = parse_session_message_body(&body(json!({
            "inputResponses": [{ "requestId": "r1", "optionId": "yes" }],
            "turnPolicy": "queue",
        })))
        .unwrap();
        assert_eq!(parsed.input_responses.unwrap().len(), 1);
        assert_eq!(parsed.turn_policy, Some(TurnPolicy::Queue));

        let cases = [
            (
                json!({}),
                "Expected a non-empty 'message' or a non-empty 'inputResponses' array.",
            ),
            (
                json!({ "message": "hi", "inputResponses": [{ "requestId": "r" }] }),
                "'message' and 'inputResponses' are mutually exclusive.",
            ),
            (
                json!({ "continuationToken": "x" }),
                "Session-ID routes do not accept 'continuationToken'.",
            ),
            (
                json!({ "inputResponses": [] }),
                "Expected 'inputResponses' to be a non-empty array.",
            ),
            (
                json!({ "inputResponses": [{ "nope": 1 }] }),
                "Expected every 'inputResponses' entry to match the HITL response schema.",
            ),
            (
                json!({ "message": "hi", "turnPolicy": "later" }),
                "Expected 'turnPolicy' to be either 'queue' or 'steer'.",
            ),
            (
                json!({ "message": "hi", "clientContext": [""] }),
                "Expected 'clientContext' array entries to be non-empty strings.",
            ),
        ];
        for (value, expected) in cases {
            let (_, message) = error_of(parse_session_message_body(&body(value)).unwrap_err());
            assert_eq!(message, expected);
        }
    }

    #[test]
    fn parses_control_bodies_and_query_params() {
        let request = ChannelRequest::new(
            Method::POST,
            url::Url::parse("http://localhost/x?startIndex=-3&includeTailIndex=1").unwrap(),
        );
        assert_eq!(parse_start_index(&request).unwrap(), Some(-3));
        assert!(parse_include_tail_index(&request));
        let bad = ChannelRequest::new(
            Method::GET,
            url::Url::parse("http://localhost/x?startIndex=1.5").unwrap(),
        );
        assert!(parse_start_index(&bad).is_err());

        let blank =
            ChannelRequest::new(Method::POST, url::Url::parse("http://localhost/x").unwrap())
                .with_body("  ");
        assert_eq!(
            parse_cancel_turn_body(&blank).unwrap(),
            ParsedCancelTurnBody::default()
        );
        let cancel = blank
            .clone()
            .with_json_body(&json!({ "turnId": "t", "tasks": true, "taskId": "k" }));
        assert_eq!(
            parse_cancel_turn_body(&cancel).unwrap(),
            ParsedCancelTurnBody {
                task_id: Some("k".into()),
                tasks: Some(true),
                turn_id: Some("t".into())
            }
        );
        let bad_cancel = blank.clone().with_json_body(&json!({ "tasks": "yes" }));
        assert_eq!(
            error_of(parse_cancel_turn_body(&bad_cancel).unwrap_err()).1,
            "Expected 'tasks' to be a boolean."
        );
        let reset = blank.clone().with_json_body(&json!({ "reason": "done" }));
        assert_eq!(parse_reset_body(&reset).unwrap().as_deref(), Some("done"));
        let invalid = blank.clone().with_body("{");
        assert_eq!(
            error_of(parse_json_request(&invalid).unwrap_err()).1,
            "Invalid JSON body."
        );
        let array = blank.with_body("[]");
        assert_eq!(
            error_of(parse_json_request(&array).unwrap_err()).1,
            "Expected a JSON object."
        );

        assert_eq!(stream_event_limit(None, None), None);
        assert_eq!(stream_event_limit(None, Some(4)), Some(5));
        assert_eq!(stream_event_limit(Some(2), Some(4)), Some(3));
        assert_eq!(stream_event_limit(Some(-2), Some(4)), Some(2));
        assert_eq!(stream_event_limit(Some(9), Some(4)), Some(0));
    }

    fn cancel_request() -> ChannelRequest {
        ChannelRequest::new(
            Method::POST,
            url::Url::parse("https://eve.test/eve/v1/session/session_1/cancel").unwrap(),
        )
    }

    /// eve `eve-channel/request.cancel.test.ts`: "parses session-owned task cancellation" and
    /// `it.each` "rejects a non-boolean tasks value %o".
    #[test]
    fn parses_cancel_turn_bodies() {
        let cancel = cancel_request().with_json_body(&json!({ "tasks": true, "turnId": "turn_1" }));
        assert_eq!(
            parse_cancel_turn_body(&cancel).unwrap(),
            ParsedCancelTurnBody {
                tasks: Some(true),
                turn_id: Some("turn_1".into()),
                task_id: None,
            }
        );

        for tasks in [JsonValue::Null, json!(1), json!("true"), json!([])] {
            let request = cancel_request().with_json_body(&json!({ "tasks": tasks }));
            let (status, message) = error_of(parse_cancel_turn_body(&request).unwrap_err());
            assert_eq!(status, StatusCode::BAD_REQUEST, "tasks={tasks:?}");
            assert_eq!(message, "Expected 'tasks' to be a boolean.");
        }
    }

    #[test]
    fn upload_policy_rejections_carry_violations() {
        let policy = UploadPolicy::Config(adam_channel::upload_policy::UploadPolicyConfig {
            max_bytes: 2,
            allowed_media_types: adam_channel::upload_policy::AllowedMediaTypes::Any,
        });
        let message = UserContent::Parts(vec![UserContentPart::File {
            data: FileData::Text("aGVsbG8=".into()),
            filename: Some("a.txt".into()),
            media_type: "text/plain".into(),
            provider_options: None,
        }]);
        let response = check_upload_policy(Some(&message), &policy).unwrap();
        assert_eq!(response.status, StatusCode::PAYLOAD_TOO_LARGE);
        let json = response.body_json::<JsonValue>().unwrap();
        assert_eq!(json["violations"][0]["kind"], "too-large");
        assert_eq!(json["violations"][0]["filename"], "a.txt");
        assert!(check_upload_policy(Some(&UserContent::text("hi")), &policy).is_none());
    }

    #[tokio::test]
    async fn ndjson_streams_start_with_a_blank_line_and_honor_limits() {
        let events = futures::stream::iter(vec![
            Ok(StreamEvent {
                body: adam_protocol::StreamEventBody::SessionCompleted,
                meta: None,
            }),
            Ok(StreamEvent {
                body: adam_protocol::StreamEventBody::SessionCompleted,
                meta: None,
            }),
        ]);
        let stream = serialize_as_ndjson(
            Box::pin(events),
            adam_definitions::CancelToken::new(),
            Some(1),
            false,
        );
        let chunks: Vec<Bytes> = stream.map(|c| c.unwrap()).collect().await;
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0], Bytes::from_static(b"\n"));
        assert!(
            std::str::from_utf8(&chunks[1])
                .unwrap()
                .contains("session.completed")
        );

        let empty = serialize_as_ndjson(
            Box::pin(futures::stream::empty()),
            adam_definitions::CancelToken::new(),
            Some(0),
            true,
        );
        let chunks: Vec<Bytes> = empty.map(|c| c.unwrap()).collect().await;
        assert_eq!(chunks, vec![Bytes::from_static(b"\n")]);
    }

    #[tokio::test(start_paused = true)]
    async fn leased_streams_heartbeat_and_end_the_lease() {
        let stream = serialize_as_ndjson(
            Box::pin(futures::stream::pending()),
            adam_definitions::CancelToken::new(),
            None,
            true,
        );
        let chunks: Vec<Bytes> = stream.map(|c| c.unwrap()).collect().await;
        // Leading blank + 5 heartbeats (10s..50s) + lease-ended control at 60s.
        assert_eq!(chunks.len(), 7);
        let last = std::str::from_utf8(chunks.last().unwrap()).unwrap();
        assert_eq!(last, "{\"$eve\":\"stream.lease-ended\",\"version\":1}\n");
    }

    /// eve `eve-channel/request.task-policy.test.ts`: "validates policy at %s" (the create and
    /// session-message parsers).
    #[test]
    fn validates_policy_at_create_and_session_message_bodies() {
        type Parse = fn(&JsonObject) -> Result<Option<TaskDeliveryPolicy>, ChannelResponse>;
        let parsers: [Parse; 2] = [
            |payload| parse_create_body(payload).map(|parsed| parsed.task_delivery_policy),
            |payload| parse_session_message_body(payload).map(|parsed| parsed.task_delivery_policy),
        ];
        for parse in parsers {
            for (value, policy) in [
                ("auto", TaskDeliveryPolicy::Auto),
                ("cohort", TaskDeliveryPolicy::Cohort),
            ] {
                assert_eq!(
                    parse(&body(
                        json!({ "message": "Prepare reports", "taskDeliveryPolicy": value })
                    ))
                    .unwrap(),
                    Some(policy)
                );
            }
            let (status, _) =
                error_of(parse(&body(json!({ "taskDeliveryPolicy": "cohort" }))).unwrap_err());
            assert_eq!(status, StatusCode::BAD_REQUEST);
            let (status, message) = error_of(
                parse(&body(json!({
                    "message": "Prepare reports",
                    "taskDeliveryPolicy": "individual",
                })))
                .unwrap_err(),
            );
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert!(message.contains("taskDeliveryPolicy"), "{message}");
        }
    }
}

/// Explicit projection selection; unsupported requests never silently downgrade.
pub fn delivery_profile(request: &ChannelRequest) -> Result<bool, ChannelResponse> {
    match request.header(EVE_STREAM_VERSION_HEADER) {
        None | Some("25") => Ok(false),
        Some("27") => Ok(true),
        Some(_) => Err(delivery_rejection(
            bad_request("Unsupported session stream version."),
            "DELIVERY_PROFILE_UNSUPPORTED",
        )),
    }
}

/// Marks only a proven pre-admission refusal. Never use this after a runtime dispatch.
pub fn delivery_rejection(mut response: ChannelResponse, code: &str) -> ChannelResponse {
    let mut value = response
        .body_json::<JsonValue>()
        .unwrap_or_else(|_| serde_json::json!({"error":"Delivery request refused."}));
    if !value.is_object() {
        value = serde_json::json!({"error":"Delivery request refused."});
    }
    value["ok"] = false.into();
    value["code"] = code.into();
    response.body = adam_channel::http::ResponseBody::Bytes(Bytes::from(
        serde_json::to_vec(&value).expect("JSON response"),
    ));
    response
        .with_header(EVE_STREAM_VERSION_HEADER, "27")
        .with_header("content-type", "application/json")
        .with_header("cache-control", "no-store")
}

/// Stable public identity from a provided key; payload contents are never an identity.
pub fn delivery_id_from_key(key: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"eve:delivery:");
    hash.update(key.as_bytes());
    let digest = hash.finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x80;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).to_string()
}

pub fn delivery_idempotency_key(payload: &JsonObject) -> Result<Option<String>, ChannelResponse> {
    let key = match payload.get("idempotencyKey") {
        None => None,
        Some(JsonValue::String(key)) => Some(key.clone()),
        Some(_) => {
            return Err(delivery_rejection(
                bad_request("Expected a nonempty idempotencyKey."),
                "DELIVERY_INVALID_INPUT",
            ));
        }
    };
    adam_protocol::session::validate_delivery_idempotency_key(key.as_deref()).map_err(|_| {
        delivery_rejection(
            bad_request("Invalid idempotencyKey."),
            "DELIVERY_INVALID_INPUT",
        )
    })?;
    Ok(key)
}

/// Converts modern answer names into the same validated native answer parser as legacy sends.
pub fn parse_delivery_message_body(
    payload: &JsonObject,
) -> Result<ParsedSessionMessageBody, ChannelResponse> {
    if payload.contains_key("inputResponses") || payload.contains_key("deliveryId") {
        return Err(delivery_rejection(
            bad_request("Use answers and idempotencyKey with the delivery profile."),
            "DELIVERY_INVALID_INPUT",
        ));
    }
    let mut native = payload.clone();
    if let Some(answers) = native.remove("answers") {
        if payload.contains_key("turnPolicy") || payload.contains_key("taskDeliveryPolicy") {
            return Err(delivery_rejection(
                bad_request("Answers cannot change turn or task policy."),
                "DELIVERY_INVALID_INPUT",
            ));
        }
        let answers = answers
            .as_array()
            .filter(|answers| !answers.is_empty())
            .ok_or_else(|| {
                delivery_rejection(
                    bad_request("Expected a nonempty answers array."),
                    "DELIVERY_INVALID_INPUT",
                )
            })?;
        let mut converted = Vec::with_capacity(answers.len());
        for answer in answers {
            let mut answer = answer.as_object().cloned().ok_or_else(|| {
                delivery_rejection(bad_request("Invalid answer."), "DELIVERY_INVALID_INPUT")
            })?;
            if answer
                .keys()
                .any(|key| !matches!(key.as_str(), "interactionId" | "optionId" | "text"))
            {
                return Err(delivery_rejection(
                    bad_request("Unexpected answer field."),
                    "DELIVERY_INVALID_INPUT",
                ));
            }
            let id = answer
                .remove("interactionId")
                .and_then(|value| {
                    value
                        .as_str()
                        .filter(|id| !id.is_empty())
                        .map(str::to_owned)
                })
                .ok_or_else(|| {
                    delivery_rejection(
                        bad_request("An answer requires interactionId."),
                        "DELIVERY_INVALID_INPUT",
                    )
                })?;
            answer.insert("requestId".into(), id.into());
            converted.push(JsonValue::Object(answer));
        }
        native.insert("inputResponses".into(), converted.into());
    }
    parse_session_message_body(&native)
        .map_err(|response| delivery_rejection(response, "DELIVERY_INVALID_INPUT"))
}

pub async fn create_delivery_stream_response(
    request: &ChannelRequest,
    session: &Session,
) -> ChannelResponse {
    if !session.runtime().supports_delivery_publication() {
        return delivery_rejection(
            json_error(StatusCode::CONFLICT, "Delivery publication is unavailable."),
            "DELIVERY_PROFILE_UNSUPPORTED",
        );
    }
    match session
        .runtime()
        .has_session_publication_baseline(&session.id)
        .await
    {
        Ok(true) => {}
        Ok(false) if parse_include_tail_index(request) => {
            // A finite retained-history read reconstructs its prefix in the original event
            // namespace. It does not turn that session into a modern receipt publisher.
            let start = match parse_start_index(request) {
                Ok(start) => start,
                Err(response) => return delivery_rejection(response, "DELIVERY_INVALID_INPUT"),
            };
            let snapshot = match session.get_current_history_snapshot(start).await {
                Ok(snapshot) => snapshot,
                Err(error) => return session_history_error_response(error.as_ref()),
            };
            return ChannelResponse::stream(
                StatusCode::OK,
                serialize_delivery_lines(snapshot.lines, request.abort.clone(), None),
            )
            .with_header("cache-control", "no-store, no-transform")
            .with_header("content-type", EVE_MESSAGE_STREAM_CONTENT_TYPE)
            .with_header("x-accel-buffering", "no")
            .with_header(EVE_SESSION_ID_HEADER, &session.id)
            .with_header(EVE_STREAM_FORMAT_HEADER, EVE_MESSAGE_STREAM_FORMAT)
            .with_header(EVE_STREAM_VERSION_HEADER, "27")
            .with_header(
                EVE_STREAM_TAIL_INDEX_HEADER,
                &snapshot.tail_index.to_string(),
            );
        }
        Ok(false) => {
            let start = match parse_start_index(request) {
                Ok(start) => start,
                Err(response) => return delivery_rejection(response, "DELIVERY_INVALID_INPUT"),
            };
            let lines = match session.get_current_history_follow(start).await {
                Ok(lines) => lines,
                Err(error)
                    if matches!(
                        error.downcast_ref::<adam_channel::delivery::DeliveryRuntimeError>(),
                        Some(
                            adam_channel::delivery::DeliveryRuntimeError::UnsupportedSession
                                | adam_channel::delivery::DeliveryRuntimeError::UnsupportedProfile
                        )
                    ) =>
                {
                    return delivery_rejection(
                        json_error(
                            StatusCode::CONFLICT,
                            "Session has no delivery publication baseline.",
                        ),
                        "DELIVERY_SESSION_UNSUPPORTED",
                    );
                }
                Err(error) => return session_history_error_response(error.as_ref()),
            };
            return ChannelResponse::stream(
                StatusCode::OK,
                serialize_delivery_lines(lines, request.abort.clone(), None),
            )
            .with_header("cache-control", "no-store, no-transform")
            .with_header("content-type", EVE_MESSAGE_STREAM_CONTENT_TYPE)
            .with_header("x-accel-buffering", "no")
            .with_header(EVE_SESSION_ID_HEADER, &session.id)
            .with_header(EVE_STREAM_FORMAT_HEADER, EVE_MESSAGE_STREAM_FORMAT)
            .with_header(EVE_STREAM_VERSION_HEADER, "27");
        }
        Err(error) => return session_history_error_response(error.as_ref()),
    }
    let requested = match parse_start_index(request) {
        Ok(index) => index,
        Err(response) => return delivery_rejection(response, "DELIVERY_INVALID_INPUT"),
    };
    let include_tail = parse_include_tail_index(request);
    let tail = if include_tail || requested.is_some_and(|index| index < 0) {
        match session.get_session_line_tail().await {
            Ok(tail) => Some(tail),
            Err(error) => return session_history_error_response(error.as_ref()),
        }
    } else {
        None
    };
    let start = requested.map(|index| {
        if index < 0 {
            (tail.unwrap_or(-1) + 1 + index).max(0)
        } else {
            index
        }
    });
    let lines = match session
        .get_session_lines(adam_channel::delivery::SessionLineReadOptions { start_index: start })
        .await
    {
        Ok(lines) => lines,
        Err(error) => return session_history_error_response(error.as_ref()),
    };
    let limit = if include_tail {
        stream_event_limit(start, tail)
    } else {
        None
    };
    let mut response = ChannelResponse::stream(
        StatusCode::OK,
        serialize_delivery_lines(lines, request.abort.clone(), limit),
    )
    .with_header("cache-control", "no-store, no-transform")
    .with_header("content-type", EVE_MESSAGE_STREAM_CONTENT_TYPE)
    .with_header("x-accel-buffering", "no")
    .with_header(EVE_SESSION_ID_HEADER, &session.id)
    .with_header(EVE_STREAM_FORMAT_HEADER, EVE_MESSAGE_STREAM_FORMAT)
    .with_header(EVE_STREAM_VERSION_HEADER, "27");
    if include_tail && let Some(tail) = tail {
        response = response.with_header(EVE_STREAM_TAIL_INDEX_HEADER, &tail.to_string());
    }
    response
}

fn serialize_delivery_lines(
    mut lines: adam_channel::delivery::SessionLineStream,
    abort: adam_definitions::CancelToken,
    limit: Option<u64>,
) -> BoxStream<'static, Result<Bytes, BoxError>> {
    Box::pin(async_stream::stream! {
        yield Ok(Bytes::from_static(b"\n"));
        if limit == Some(0) { return; }
        let deadline = tokio::time::Instant::now() + SESSION_STREAM_LEASE;
        let mut count = 0;
        loop {
            tokio::select! {
                biased;
                _ = abort.cancelled() => return,
                _ = tokio::time::sleep_until(deadline) => {
                    yield Ok(Bytes::from_static(b"{\"$eve\":\"stream.lease-ended\"}\n")); return;
                },
                next = lines.next() => match next {
                    Some(Ok(bytes)) => {
                        let mut bytes = bytes.to_vec();
                        if !bytes.ends_with(b"\n") { bytes.push(b'\n'); }
                        yield Ok(Bytes::from(bytes));
                        count += 1;
                        if limit == Some(count) { return; }
                    },
                    Some(Err(error)) => { yield Err(error); return; },
                    None => { yield Ok(Bytes::from_static(b"{\"$eve\":\"stream.ended\"}\n")); return; },
                },
                _ = tokio::time::sleep(SESSION_STREAM_HEARTBEAT) => {
                    yield Ok(Bytes::from_static(b"{\"$eve\":\"heartbeat\"}\n"));
                },
            }
        }
    })
}

#[cfg(test)]
mod delivery_contract_tests {
    use super::*;
    use http::Method;

    #[test]
    fn modern_projection_is_explicit_and_unknown_versions_refuse() {
        let request = ChannelRequest::new(
            Method::GET,
            "http://localhost/eve/v1/session/s/stream".parse().unwrap(),
        );
        assert!(!delivery_profile(&request).unwrap());
        assert!(
            delivery_profile(&request.clone().with_header(EVE_STREAM_VERSION_HEADER, "27"))
                .unwrap()
        );
        let refusal =
            delivery_profile(&request.with_header(EVE_STREAM_VERSION_HEADER, "26")).unwrap_err();
        assert_eq!(refusal.header(EVE_STREAM_VERSION_HEADER), Some("27"));
        assert_eq!(
            refusal.body_json::<JsonValue>().unwrap()["code"],
            "DELIVERY_PROFILE_UNSUPPORTED"
        );
    }

    #[test]
    fn modern_answers_use_native_validation_and_cannot_change_turn_policy() {
        let valid =
            serde_json::json!({"answers":[{"interactionId":"request-a","optionId":"approve"}]})
                .as_object()
                .unwrap()
                .clone();
        let parsed = parse_delivery_message_body(&valid).unwrap();
        assert_eq!(parsed.input_responses.unwrap()[0].request_id, "request-a");
        for extra in [
            serde_json::json!({"message":"also work"}),
            serde_json::json!({"turnPolicy":"steer"}),
            serde_json::json!({"taskDeliveryPolicy":"auto"}),
        ] {
            let mut mixed = valid.clone();
            mixed.extend(extra.as_object().unwrap().clone());
            assert_eq!(
                parse_delivery_message_body(&mixed).unwrap_err().status,
                StatusCode::BAD_REQUEST
            );
        }
        assert!(parse_delivery_message_body(serde_json::json!({"answers":[{"interactionId":"r","requestId":"foreign","optionId":"approve"}]}).as_object().unwrap()).is_err());
    }

    #[test]
    fn provided_keys_have_stable_bounded_public_identity() {
        let a = delivery_id_from_key("same-provided-key");
        assert_eq!(a, "3b294292-e043-8671-bcbd-6853be734137");
        assert_eq!(a, delivery_id_from_key("same-provided-key"));
        assert_ne!(a, delivery_id_from_key("another-key"));
        assert_eq!(uuid::Uuid::parse_str(&a).unwrap().get_version_num(), 8);
        assert!(
            delivery_idempotency_key(
                serde_json::json!({"idempotencyKey":""})
                    .as_object()
                    .unwrap()
            )
            .is_err()
        );
    }
}
