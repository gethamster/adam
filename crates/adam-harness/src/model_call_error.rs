//! Model-call error classification and diagnostics (`harness/model-call-error.ts`).

use adam_model::ModelError;
use adam_protocol::{FailureCode, FailureEffect, FailureEnvelope, JsonObject, JsonValue};
use regex::Regex;
use std::sync::LazyLock;

use crate::error::HarnessError;
use crate::semantic_errors::{SemanticErrorTag, summarize_known_error};
use crate::turn_cancellation::is_turn_cancellation;

const RESPONSE_BODY_SNIPPET_LIMIT: usize = 1_000;
const API_ERROR_SUMMARY_LIMIT: usize = 800;
const GATEWAY_MODEL_REQUEST_REJECTED_MESSAGE: &str =
    "AI Gateway rejected the model request before the agent produced a response.";

static UNSUPPORTED_TOOL_TYPE_REGEX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#"(?i)tool type ['"]([\w.-]+)['"] is not supported"#).unwrap());

/// The most informative human-readable rejection a model-call error carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpstreamRejectionSummary {
    pub name: String,
    pub message: String,
}

#[derive(Clone, Debug, Default, PartialEq)]
struct ModelCallErrorSignals {
    api_call_error: bool,
    api_error_message: Option<String>,
    gateway_name: Option<String>,
    gateway_type: Option<String>,
    generation_id: Option<String>,
    response_body_snippet: Option<String>,
    status_code: Option<u16>,
    upstream_message: Option<String>,
    upstream_status_code: Option<u16>,
    upstream_type: Option<String>,
}

/// The recovery policy for a model-call failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelCallErrorClass {
    Retry,
    Recoverable,
    Terminal,
}

/// Only a typed, runtime-authored refusal can supply admission reason metadata.
pub(crate) fn model_admission_refusal(error: &HarnessError) -> Option<(&str, bool)> {
    error.chain().find_map(|candidate| match candidate {
        HarnessError::Model(model) => match model.as_ref() {
            ModelError::AdmissionRefused {
                reason, retryable, ..
            } => Some((reason.as_str(), *retryable)),
            _ => None,
        },
        _ => None,
    })
}

pub fn extract_upstream_rejection_message(
    error: &HarnessError,
) -> Option<UpstreamRejectionSummary> {
    let signals = read_model_call_error_signals(error);
    if is_transient_http_status(signals.status_code.or(signals.upstream_status_code)) {
        return None;
    }
    if let Some(message) = &signals.api_error_message {
        return Some(UpstreamRejectionSummary {
            name: upstream_rejection_name(&signals),
            message: message.clone(),
        });
    }
    if signals.status_code == Some(400) && is_gateway_error_signal(&signals) {
        return Some(UpstreamRejectionSummary {
            name: "AI Gateway model request rejected".into(),
            message: GATEWAY_MODEL_REQUEST_REJECTED_MESSAGE.into(),
        });
    }
    format_api_call_error_fallback(&signals).map(|message| UpstreamRejectionSummary {
        name: upstream_rejection_name(&signals),
        message,
    })
}

fn upstream_rejection_name(signals: &ModelCallErrorSignals) -> String {
    if is_gateway_error_signal(signals) {
        "AI Gateway model request rejected".into()
    } else {
        "Model provider API error".into()
    }
}

fn is_transient_http_status(status: Option<u16>) -> bool {
    matches!(status, Some(408) | Some(429)) || status.is_some_and(|s| s >= 500)
}

/// eve reads `responseBody` / `data` off one throwable at a time (`readStringField(candidate,
/// ...)`), never through its cause chain. [`HarnessError::response_body`] and
/// [`HarnessError::response_data`] search the whole chain, which would make an outer gateway
/// wrapper answer with its upstream's body and report the wrapper's status as the upstream one.
fn own_response_body(error: &HarnessError) -> Option<String> {
    match error {
        HarnessError::Model(model) => match model.as_ref() {
            ModelError::ApiCall { body, .. } => Some(body.clone()),
            _ => None,
        },
        HarnessError::Shape(shape) => shape.response_body.clone(),
        _ => None,
    }
}

fn own_response_data(error: &HarnessError) -> Option<JsonValue> {
    match error {
        HarnessError::Model(model) => match model.as_ref() {
            ModelError::ApiCall { data, .. } => data.clone(),
            _ => None,
        },
        HarnessError::Shape(shape) => shape.data.clone(),
        _ => None,
    }
}

/// The distinct upstream tool types referenced by any "tool type 'X' is not supported"
/// rejection in the error's provider attempt list.
pub fn extract_unsupported_provider_tool_types(error: &HarnessError) -> Vec<String> {
    let mut found: Vec<String> = Vec::new();
    for candidate in error.chain() {
        if let Some(data) = own_response_data(candidate) {
            collect_unsupported_tool_types(&data, &mut found);
        }
        if let Some(body) = own_response_body(candidate) {
            match serde_json::from_str::<JsonValue>(&body) {
                Ok(value) => collect_unsupported_tool_types(&value, &mut found),
                Err(_) => {
                    if let Some(captures) = UNSUPPORTED_TOOL_TYPE_REGEX.captures(&body)
                        && let Some(kind) = captures.get(1)
                        && !found.iter().any(|f| f == kind.as_str())
                    {
                        found.push(kind.as_str().to_string());
                    }
                }
            }
        }
    }
    found
}

fn collect_unsupported_tool_types(value: &JsonValue, out: &mut Vec<String>) {
    match value {
        JsonValue::String(text) => {
            if let Some(captures) = UNSUPPORTED_TOOL_TYPE_REGEX.captures(text)
                && let Some(kind) = captures.get(1)
                && !out.iter().any(|f| f == kind.as_str())
            {
                out.push(kind.as_str().to_string());
            }
        }
        JsonValue::Array(items) => items
            .iter()
            .for_each(|item| collect_unsupported_tool_types(item, out)),
        JsonValue::Object(object) => object
            .values()
            .for_each(|item| collect_unsupported_tool_types(item, out)),
        _ => {}
    }
}

/// Compact, structured diagnostics lifted into `step.failed.details`.
pub fn extract_model_call_error_details(error: &HarnessError) -> JsonObject {
    let signals = read_model_call_error_signals(error);
    let mut details = JsonObject::new();
    if let Some((reason, retryable)) = model_admission_refusal(error) {
        details.insert(
            "personFacingReason".into(),
            JsonValue::String(reason.into()),
        );
        details.insert("retryable".into(), JsonValue::Bool(retryable));
    }
    if let HarnessError::ContentFiltered { generation_id } = error {
        details.insert(
            "finishReason".into(),
            JsonValue::String("content-filter".into()),
        );
        append_string(&mut details, "generationId", generation_id.as_deref());
    }
    append_string(
        &mut details,
        "apiErrorMessage",
        signals.api_error_message.as_deref(),
    );
    append_string(&mut details, "gatewayName", signals.gateway_name.as_deref());
    append_string(&mut details, "gatewayType", signals.gateway_type.as_deref());
    if let Some(status) = signals.status_code {
        details.insert("statusCode".into(), JsonValue::from(status));
    }
    append_string(
        &mut details,
        "generationId",
        signals.generation_id.as_deref(),
    );
    if let Some(status) = signals.upstream_status_code {
        details.insert("upstreamStatusCode".into(), JsonValue::from(status));
    }
    append_string(
        &mut details,
        "upstreamType",
        signals.upstream_type.as_deref(),
    );
    append_string(
        &mut details,
        "upstreamMessage",
        signals.upstream_message.as_deref(),
    );
    append_string(
        &mut details,
        "responseBodySnippet",
        signals.response_body_snippet.as_deref(),
    );
    details
}

fn append_string(target: &mut JsonObject, key: &str, value: Option<&str>) {
    if let Some(value) = value
        && !value.is_empty()
    {
        target.insert(key.to_string(), JsonValue::String(value.to_string()));
    }
}

/// True when the error (or any cause) is the model client's "no output generated" rejection.
pub fn is_no_output_generated_error(error: &HarnessError) -> bool {
    error
        .links()
        .iter()
        .any(|link| link.name.as_deref() == Some("AI_NoOutputGeneratedError"))
}

/// Classifies a model-call failure into the runtime's recovery policy.
pub fn classify_model_call_error(error: &HarnessError) -> ModelCallErrorClass {
    if is_turn_cancellation(error) {
        return ModelCallErrorClass::Terminal;
    }
    if error.is_compaction_over_limit() {
        return ModelCallErrorClass::Recoverable;
    }
    if model_admission_refusal(error).is_some() {
        return ModelCallErrorClass::Recoverable;
    }
    if error.is_empty_model_response() {
        return ModelCallErrorClass::Recoverable;
    }
    // An origin that states the effect decides the class: only a call that did nothing and
    // can succeed later is sent again as it is.
    if let Some((effect, retryable, _)) = stated_call_failure(error) {
        return match (effect, retryable) {
            (FailureEffect::None, true) => ModelCallErrorClass::Retry,
            (FailureEffect::None, false) => ModelCallErrorClass::Terminal,
            (FailureEffect::Unknown | FailureEffect::Done, _) => ModelCallErrorClass::Recoverable,
        };
    }
    if summarize_known_error(error).is_some_and(|summary| summary.id == "model-context-overflow") {
        return ModelCallErrorClass::Recoverable;
    }
    if error.is_model_stream_stalled() || has_retryable_flag(error) {
        return ModelCallErrorClass::Retry;
    }
    if let Some(summary) = summarize_known_error(error) {
        if summary.has_tag(SemanticErrorTag::Recoverable) {
            return ModelCallErrorClass::Recoverable;
        }
        if summary.has_tag(SemanticErrorTag::Config) {
            return ModelCallErrorClass::Terminal;
        }
        if summary.has_tag(SemanticErrorTag::Transient) {
            return ModelCallErrorClass::Retry;
        }
    }
    let signals = read_model_call_error_signals(error);
    if signals.status_code == Some(402) {
        return ModelCallErrorClass::Recoverable;
    }
    if is_retryable_gateway_type(signals.upstream_type.as_deref()) {
        return ModelCallErrorClass::Retry;
    }
    if is_terminal_gateway_type(signals.upstream_type.as_deref())
        || signals.gateway_type.as_deref() == Some("invalid_request_error")
        || signals.gateway_name.as_deref() == Some("GatewayInvalidRequestError")
    {
        return ModelCallErrorClass::Terminal;
    }
    if let Some(status) = signals.status_code {
        if status == 408 || status == 409 || status == 429 || status >= 500 {
            return ModelCallErrorClass::Retry;
        }
        if is_ambiguous_gateway_internal_bad_request(&signals) {
            return ModelCallErrorClass::Recoverable;
        }
        if (400..500).contains(&status) {
            return ModelCallErrorClass::Terminal;
        }
    }
    ModelCallErrorClass::Recoverable
}

/// The effect, retry decision and pause hint of a typed [`ModelError::CallFailed`].
fn stated_call_failure(error: &HarnessError) -> Option<(FailureEffect, bool, Option<u64>)> {
    error.chain().find_map(|candidate| match candidate {
        HarnessError::Model(model) => match model.as_ref() {
            ModelError::CallFailed {
                effect,
                retryable,
                retry_after_ms,
                ..
            } => Some((*effect, *retryable, *retry_after_ms)),
            _ => None,
        },
        _ => None,
    })
}

/// What the harness does with a failed model call once the short retries are used up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ModelCallRecovery {
    /// A new model call on the same conversation can succeed. The harness reissues the step
    /// inside the turn's recovery budget.
    Reissue,
    /// The same call fails the same way. The turn stops with the failure and is not reissued.
    Stop,
    /// Only a person can decide: a spent budget, a refused admission. The turn stops as it did
    /// before the envelope existed, and nothing is reissued.
    Person,
}

/// A failed model call as the harness acts on it and reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ModelCallFailure {
    pub code: FailureCode,
    pub effect: FailureEffect,
    pub retryable: bool,
    pub retry_after_ms: Option<u64>,
    pub recovery: ModelCallRecovery,
    /// The HTTP status a rejected call was answered with; the envelope's `reason` names it.
    pub upstream_status: Option<u16>,
}

impl ModelCallFailure {
    pub fn envelope(&self) -> FailureEnvelope {
        let envelope =
            FailureEnvelope::new(self.code, self.effect, self.retryable, self.retry_after_ms);
        match self.upstream_status {
            Some(status) => envelope.with_upstream_status(status),
            None => envelope,
        }
    }

    fn new(
        code: FailureCode,
        effect: FailureEffect,
        retryable: bool,
        recovery: ModelCallRecovery,
    ) -> Self {
        ModelCallFailure {
            code,
            effect,
            retryable,
            retry_after_ms: None,
            recovery,
            upstream_status: None,
        }
    }
}

/// Maps a model-call failure onto the failure envelope and its recovery.
///
/// A failure that states its effect ([`ModelError::CallFailed`]) is taken at its word. For
/// every other failure the effect follows from what is known: an answer with an HTTP status
/// did nothing, and a failure nobody classified may have reached the model.
pub fn describe_model_call_failure(error: &HarnessError) -> ModelCallFailure {
    use FailureCode as Code;
    use FailureEffect as Effect;
    use ModelCallRecovery as Recovery;

    if let Some((_, retryable)) = model_admission_refusal(error) {
        return ModelCallFailure::new(
            Code::ModelAccessRefused,
            Effect::None,
            retryable,
            Recovery::Person,
        );
    }
    if error.is_empty_model_response() {
        return ModelCallFailure::new(Code::ModelReplyEmpty, Effect::None, true, Recovery::Reissue);
    }
    if error.is_model_stream_stalled() {
        return ModelCallFailure::new(
            Code::ModelCallOutcomeUnknown,
            Effect::Unknown,
            true,
            Recovery::Reissue,
        );
    }
    if error.is_content_filtered() {
        return ModelCallFailure::new(
            Code::ModelReplyFiltered,
            Effect::None,
            false,
            Recovery::Stop,
        );
    }
    if summarize_known_error(error)
        .is_some_and(|summary| summary.has_tag(SemanticErrorTag::Refused))
    {
        return ModelCallFailure::new(
            Code::ModelRequestRefused,
            Effect::None,
            false,
            Recovery::Stop,
        );
    }
    if let Some((effect, retryable, retry_after_ms)) = stated_call_failure(error) {
        let (code, recovery) = match (effect, retryable) {
            (Effect::None, true) => (Code::ModelCallUnavailable, Recovery::Reissue),
            // The origin did not send the call and says that sending it again does not help.
            (Effect::None, false) => (Code::ModelCallNotStarted, Recovery::Stop),
            (Effect::Unknown, true) => (Code::ModelCallOutcomeUnknown, Recovery::Reissue),
            (Effect::Unknown, false) => (Code::ModelCallOutcomeUnknown, Recovery::Stop),
            (Effect::Done, _) => (Code::ModelReplyUnusable, Recovery::Stop),
        };
        return ModelCallFailure {
            code,
            effect,
            // A call that was done is never made again, whatever its origin said.
            retryable: retryable && effect != Effect::Done,
            retry_after_ms,
            recovery,
            upstream_status: None,
        };
    }
    match classify_model_call_error(error) {
        ModelCallErrorClass::Retry => ModelCallFailure::new(
            Code::ModelCallUnavailable,
            Effect::None,
            true,
            Recovery::Reissue,
        ),
        ModelCallErrorClass::Terminal => {
            let config = summarize_known_error(error)
                .is_some_and(|summary| summary.has_tag(SemanticErrorTag::Config));
            if config {
                return ModelCallFailure::new(
                    Code::ModelConfigurationInvalid,
                    Effect::None,
                    false,
                    Recovery::Stop,
                );
            }
            // A provider's own refusal returned above, through the catalog's `Refused` rules.
            // Any other client error is a rejection: it names the status it was answered
            // with, whichever hop on the route (relay, gateway, provider) sent it.
            let signals = read_model_call_error_signals(error);
            ModelCallFailure {
                upstream_status: signals.status_code.or(signals.upstream_status_code),
                ..ModelCallFailure::new(
                    Code::ModelCallRejected,
                    Effect::None,
                    false,
                    Recovery::Stop,
                )
            }
        }
        ModelCallErrorClass::Recoverable => {
            if error.is_compaction_over_limit()
                || summarize_known_error(error)
                    .is_some_and(|summary| summary.id == "model-context-overflow")
            {
                // The turn itself knows whether a new conversation has more room: see
                // `ModelCallState::over_limit_failure`.
                return ModelCallFailure::new(
                    Code::ConversationTooLong,
                    Effect::None,
                    false,
                    Recovery::Stop,
                );
            }
            let signals = read_model_call_error_signals(error);
            let person = signals.status_code == Some(402)
                || summarize_known_error(error)
                    .is_some_and(|summary| summary.has_tag(SemanticErrorTag::Recoverable));
            if person {
                ModelCallFailure::new(
                    Code::ModelAccessRefused,
                    Effect::None,
                    false,
                    Recovery::Person,
                )
            } else if signals.status_code.is_some() {
                // An answer with a status that nobody could classify (a gateway's internal
                // 400): the model did nothing, and a new call can succeed.
                ModelCallFailure::new(Code::ModelCallFailed, Effect::None, true, Recovery::Reissue)
            } else {
                ModelCallFailure::new(
                    Code::ModelCallFailed,
                    Effect::Unknown,
                    true,
                    Recovery::Reissue,
                )
            }
        }
    }
}

fn has_retryable_flag(error: &HarnessError) -> bool {
    error.chain().any(|candidate| match candidate {
        HarnessError::Model(model) => model.is_retryable(),
        _ => false,
    })
}

/// eve's `findGatewayError` reads the throwable's **own** `type` field. Only the semantic-error
/// catalog (`extractErrorSignals`) falls back to a `type` parsed out of the response body, so a
/// direct provider `AI_APICallError` whose body says `invalid_request_error` must not be mistaken
/// for an AI Gateway failure here.
fn own_error_type(error: &HarnessError) -> Option<String> {
    match error {
        HarnessError::Shape(shape) => shape.error_type.clone(),
        _ => gateway_response_type(error),
    }
}

/// adam's gateway provider surfaces an AI Gateway error response as one `ApiCall` from the
/// `gateway` provider. `@ai-sdk/gateway` turns the same response into a named `Gateway*Error`
/// whose own `type` is the body's `error.type` (`createGatewayErrorFromResponse`), so that
/// `ApiCall` carries the gateway error's own type.
fn gateway_response_type(error: &HarnessError) -> Option<String> {
    let HarnessError::Model(model) = error else {
        return None;
    };
    let ModelError::ApiCall {
        provider,
        data,
        body,
        ..
    } = model.as_ref()
    else {
        return None;
    };
    if provider != "gateway" {
        return None;
    }
    crate::error::read_gateway_type_from_body(data.as_ref()).or_else(|| {
        serde_json::from_str::<JsonValue>(body)
            .ok()
            .and_then(|body| crate::error::read_gateway_type_from_body(Some(&body)))
    })
}

/// The `Gateway*Error` class `createGatewayErrorFromResponse` builds for a response `type`.
fn gateway_error_name(error_type: &str) -> &'static str {
    match error_type {
        "authentication_error" => "GatewayAuthenticationError",
        "invalid_request_error" => "GatewayInvalidRequestError",
        "rate_limit_exceeded" => "GatewayRateLimitError",
        "model_not_found" => "GatewayModelNotFoundError",
        _ => "GatewayInternalServerError",
    }
}

fn read_model_call_error_signals(error: &HarnessError) -> ModelCallErrorSignals {
    let links = error.links();
    let gateway = error.chain().find(|candidate| {
        let own_type = own_error_type(candidate);
        candidate
            .link()
            .name
            .as_deref()
            .is_some_and(|name| name.starts_with("Gateway"))
            || own_type.as_deref().is_some_and(|t| t.ends_with("_error"))
            || own_type.as_deref() == Some("rate_limit_exceeded")
    });
    let gateway_link = gateway.map(HarnessError::link);
    let upstream = error.chain().find(|candidate| {
        candidate.link().name.as_deref() == Some("AI_APICallError")
            || own_response_body(candidate).is_some()
            || own_response_data(candidate).is_some()
    });
    let upstream_link = upstream.map(HarnessError::link);
    let response_body = upstream.and_then(own_response_body);
    let upstream_body = upstream.and_then(read_gateway_error_body);
    ModelCallErrorSignals {
        api_call_error: upstream.is_some(),
        api_error_message: upstream_body
            .as_ref()
            .and_then(|body| body.api_error_message.clone())
            .or_else(|| {
                first_informative_api_message(&[upstream_link.as_ref().map(|l| l.message.clone())])
            }),
        gateway_name: gateway.and_then(|candidate| {
            gateway_response_type(candidate)
                .map(|kind| gateway_error_name(&kind).to_string())
                .or_else(|| candidate.link().name)
        }),
        gateway_type: gateway.and_then(own_error_type),
        generation_id: upstream_body
            .as_ref()
            .and_then(|body| body.generation_id.clone()),
        response_body_snippet: response_body
            .as_deref()
            .map(|body| truncate_snippet(body, RESPONSE_BODY_SNIPPET_LIMIT)),
        status_code: gateway_link
            .as_ref()
            .and_then(|g| g.status_code)
            .or(upstream_link.as_ref().and_then(|l| l.status_code))
            .or_else(|| links.iter().find_map(|l| l.status_code)),
        upstream_message: upstream_body.as_ref().and_then(|body| body.message.clone()),
        upstream_status_code: upstream_link.as_ref().and_then(|l| l.status_code),
        upstream_type: upstream_body
            .as_ref()
            .and_then(|body| body.error_type.clone()),
    }
}

#[derive(Clone, Debug, Default)]
struct GatewayErrorBody {
    api_error_message: Option<String>,
    generation_id: Option<String>,
    message: Option<String>,
    error_type: Option<String>,
}

fn read_gateway_error_body(error: &HarnessError) -> Option<GatewayErrorBody> {
    if let Some(data) = own_response_data(error)
        && let Some(body) = read_gateway_error_body_from_value(&data)
    {
        return Some(body);
    }
    let body = own_response_body(error)?;
    let value = serde_json::from_str::<JsonValue>(&body).ok()?;
    read_gateway_error_body_from_value(&value)
}

fn read_gateway_error_body_from_value(value: &JsonValue) -> Option<GatewayErrorBody> {
    let object = value.as_object()?;
    let error = object.get("error").and_then(JsonValue::as_object);
    let generation_id = read_string(object, "generationId");
    let message = error
        .and_then(|e| read_string(e, "message"))
        .or_else(|| read_string(object, "message"));
    let error_type = error
        .and_then(|e| read_string(e, "type"))
        .or_else(|| read_string(object, "type"));
    let mut candidates = vec![message.clone()];
    candidates.extend(
        read_nested_api_error_messages(error.map(|e| JsonValue::Object(e.clone())).as_ref())
            .into_iter()
            .map(Some),
    );
    candidates.extend(
        read_nested_api_error_messages(Some(value))
            .into_iter()
            .map(Some),
    );
    let api_error_message = first_informative_api_message(&candidates);
    if message.is_none()
        && error_type.is_none()
        && generation_id.is_none()
        && api_error_message.is_none()
    {
        return None;
    }
    Some(GatewayErrorBody {
        api_error_message,
        generation_id,
        message,
        error_type,
    })
}

fn read_string(object: &JsonObject, key: &str) -> Option<String> {
    object
        .get(key)
        .and_then(JsonValue::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn read_nested_api_error_messages(value: Option<&JsonValue>) -> Vec<String> {
    let Some(object) = value.and_then(JsonValue::as_object) else {
        return Vec::new();
    };
    let mut messages = Vec::new();
    messages.extend(read_string(object, "message"));
    messages.extend(read_string(object, "error_description"));
    append_nested_api_field_messages(&mut messages, object.get("error"));
    append_nested_api_field_messages(&mut messages, object.get("code"));
    messages
}

fn append_nested_api_field_messages(out: &mut Vec<String>, value: Option<&JsonValue>) {
    match value {
        Some(JsonValue::String(text)) => out.push(text.clone()),
        Some(JsonValue::Object(object)) => {
            out.extend(read_string(object, "message"));
            out.extend(read_string(object, "error"));
            out.extend(read_string(object, "description"));
            out.extend(read_string(object, "error_description"));
            append_nested_api_field_messages(out, object.get("error"));
        }
        _ => {}
    }
}

fn first_informative_api_message(messages: &[Option<String>]) -> Option<String> {
    messages
        .iter()
        .flatten()
        .find(|message| is_informative_api_message(message))
        .map(|message| truncate_snippet(message, API_ERROR_SUMMARY_LIMIT))
}

fn is_informative_api_message(message: &str) -> bool {
    let normalized = message.trim();
    !normalized.is_empty()
        && normalized != "[object Object]"
        && normalized != "AI_APICallError"
        && normalized != "Bad Request"
        && normalized != "Internal Server Error"
}

fn format_api_call_error_fallback(signals: &ModelCallErrorSignals) -> Option<String> {
    if !signals.api_call_error {
        return None;
    }
    let status = signals.status_code.or(signals.upstream_status_code);
    let body = signals.response_body_snippet.as_deref();
    let kind = signals
        .upstream_type
        .as_deref()
        .filter(|t| is_informative_api_message(t));
    if status.is_none() && body.is_none() && kind.is_none() {
        return None;
    }
    let qualifiers: Vec<String> = [
        status.map(|s| format!("HTTP {s}")),
        kind.map(str::to_string),
    ]
    .into_iter()
    .flatten()
    .collect();
    let prefix = if qualifiers.is_empty() {
        "Model provider API request failed".to_string()
    } else {
        format!(
            "Model provider API request failed ({})",
            qualifiers.join(", ")
        )
    };
    Some(match body {
        None => format!("{prefix}."),
        Some(body) => format!("{prefix}: {body}"),
    })
}

fn is_retryable_gateway_type(kind: Option<&str>) -> bool {
    matches!(
        kind,
        Some("overloaded_error") | Some("rate_limit_exceeded") | Some("timeout_error")
    )
}

fn is_terminal_gateway_type(kind: Option<&str>) -> bool {
    matches!(
        kind,
        Some("authentication_error") | Some("invalid_request_error") | Some("model_not_found")
    )
}

fn is_gateway_error_signal(signals: &ModelCallErrorSignals) -> bool {
    signals.gateway_name.is_some() || signals.gateway_type.is_some()
}

fn is_ambiguous_gateway_internal_bad_request(signals: &ModelCallErrorSignals) -> bool {
    signals.status_code == Some(400)
        && (signals.gateway_name.as_deref() == Some("GatewayInternalServerError")
            || signals.gateway_type.as_deref() == Some("internal_server_error"))
        && (signals.upstream_type.is_none()
            || signals.upstream_type.as_deref() == Some("internal_server_error"))
}

fn truncate_snippet(value: &str, max_length: usize) -> String {
    if value.chars().count() <= max_length {
        return value.to_string();
    }
    format!(
        "{}...<truncated>",
        value.chars().take(max_length).collect::<String>()
    )
}

// eve `harness/model-call-error.test.ts`, `describe("normalizeModelStreamError")`, is eve-only
// with no port here:
// - "retains a plain provider payload for classification"
// - "returns Error instances unchanged"
// `normalizeModelStreamError` is a `toError`-style coercion of an `unknown` stream payload that
// may or may not already be a JS `Error`, with identity preserved when it already is one. adam's
// equivalent boundary, `impl From<ModelError> for HarnessError` (`error.rs`), is a total,
// compile-time-enforced conversion: `HarnessStreamPart::Error` always carries an already-built
// `HarnessError` by the time this module sees it, so there is no "maybe raw, maybe already
// normalized" case for a coercion helper to handle or for identity-preservation to be tested.
#[cfg(test)]
#[path = "model_call_error_refusal_tests.rs"]
mod refusal_tests;

#[cfg(test)]
#[path = "model_call_error_overflow_tests.rs"]
mod overflow_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn verified_context_overflow_stops_only_its_turn_and_preserves_structural_error_policy() {
        use crate::error::ErrorShape;
        let api = |status, message: &str, code: Option<&str>| {
            HarnessError::from(ModelError::ApiCall {
                provider: "openai".into(),
                status,
                message: message.into(),
                body: String::new(),
                data: code.map(|code| serde_json::json!({"error":{"code":code,"message":message}})),
                retryable: Some(true), // A broad adapter retry flag must not reissue known overflow.
            })
        };
        for status in [400, 413] {
            for message in [
                "prompt is too long",
                "exceed context limit",
                "Input is too long",
                "maximum context length",
                "exceeds the context window",
                "input token count 100 exceeds the maximum",
            ] {
                let error = api(status, message, None);
                assert_eq!(
                    classify_model_call_error(&error),
                    ModelCallErrorClass::Recoverable
                );
                let failure = describe_model_call_failure(&error);
                assert_eq!(failure.recovery, ModelCallRecovery::Stop);
                assert!(!failure.retryable);
                assert_eq!(failure.effect, FailureEffect::None);
            }
        }
        let stream = api(400, "Stream rejected", Some("context_length_exceeded"));
        assert_eq!(
            describe_model_call_failure(&stream).recovery,
            ModelCallRecovery::Stop
        );
        let split = HarnessError::Shape(ErrorShape {
            status_code: Some(400),
            message: "Invalid structure".into(),
            cause: Some(Box::new(HarnessError::message("maximum context length"))),
            ..Default::default()
        });
        assert!(summarize_known_error(&split).is_none());
        for (status, message) in [
            (400, "Invalid schema"),
            (413, "File too large"),
            (401, "maximum context length"),
            (403, "prompt is too long"),
        ] {
            let error = HarnessError::from(ModelError::ApiCall {
                provider: "fixture".into(),
                status,
                message: message.into(),
                body: String::new(),
                data: None,
                retryable: None,
            });
            assert_eq!(
                classify_model_call_error(&error),
                ModelCallErrorClass::Terminal
            );
            assert_eq!(
                describe_model_call_failure(&error).recovery,
                ModelCallRecovery::Stop
            );
        }
        let prose500 = api(500, "maximum context length", None);
        assert!(summarize_known_error(&prose500).is_none());
        assert_eq!(
            classify_model_call_error(&prose500),
            ModelCallErrorClass::Retry
        );
        let local = HarnessError::CompactionOverLimit {
            message: "fixed part exceeds window".into(),
        };
        assert_eq!(
            describe_model_call_failure(&local).recovery,
            ModelCallRecovery::Stop
        );
        let shaped = HarnessError::Shape(ErrorShape {
            name: Some("CompactionOverLimitError".into()),
            message: "untrusted shape".into(),
            ..Default::default()
        });
        assert!(!shaped.is_compaction_over_limit());
    }

    use super::*;
    use crate::error::ErrorShape;
    use serde_json::json;

    fn named(name: &str, message: &str) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            name: Some(name.into()),
            message: message.into(),
            ..Default::default()
        })
    }

    fn wrapped(message: &str, cause: HarnessError) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            message: message.into(),
            cause: Some(Box::new(cause)),
            ..Default::default()
        })
    }

    fn with_status(message: &str, status_code: u16) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            message: message.into(),
            status_code: Some(status_code),
            ..Default::default()
        })
    }

    fn coded(message: &str, code: &str) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            message: message.into(),
            code: Some(code.into()),
            ..Default::default()
        })
    }

    /// The `ai@7.0.0-canary.169+` rejection for a stream that closed after metadata.
    fn no_output_generated_error() -> HarnessError {
        named(
            "AI_NoOutputGeneratedError",
            "No output generated. The model stream ended without a finish chunk.",
        )
    }

    fn gateway_auth_error(message: &str) -> HarnessError {
        named("GatewayAuthenticationError", message)
    }

    #[derive(Default)]
    struct GatewayCase<'a> {
        gateway_name: Option<&'a str>,
        gateway_type: Option<&'a str>,
        status_code: Option<u16>,
        upstream_message: Option<&'a str>,
        upstream_status_code: Option<u16>,
        upstream_type: Option<&'a str>,
    }

    /// The `@ai-sdk/gateway` error shape: a gateway wrapper over an `AI_APICallError` that
    /// carries the upstream response body.
    fn gateway_model_call_error(case: GatewayCase<'_>) -> HarnessError {
        let upstream_message = case.upstream_message.unwrap_or("Bad Request");
        let body = json!({
            "error": { "message": upstream_message, "type": case.upstream_type },
            "generationId": "gen_test",
        });
        let gateway_name = case.gateway_name.unwrap_or("GatewayInternalServerError");
        let upstream = HarnessError::Shape(ErrorShape {
            name: Some("AI_APICallError".into()),
            message: "[object Object]".into(),
            status_code: case.upstream_status_code.or(case.status_code),
            data: Some(body.clone()),
            response_body: Some(body.to_string()),
            ..Default::default()
        });
        HarnessError::Shape(ErrorShape {
            name: Some(gateway_name.into()),
            message: format!("{gateway_name}: {upstream_message}"),
            status_code: case.status_code,
            error_type: case.gateway_type.map(str::to_string),
            cause: Some(Box::new(upstream)),
            ..Default::default()
        })
    }

    #[derive(Default)]
    struct DirectApiCase<'a> {
        data: Option<JsonValue>,
        message: Option<&'a str>,
        response_body: Option<String>,
        status_code: Option<u16>,
    }

    fn direct_api_call_error(case: DirectApiCase<'_>) -> HarnessError {
        HarnessError::Shape(ErrorShape {
            name: Some("AI_APICallError".into()),
            message: case.message.unwrap_or("AI_APICallError").into(),
            status_code: case.status_code,
            data: case.data,
            response_body: case.response_body,
            ..Default::default()
        })
    }

    // eve `harness/model-call-error.test.ts`: "matches a prototype-stripped plain-object shape"
    // is eve-only. That case checks that a raw JS object literal (never an `Error` instance, so
    // it has no `Error.prototype` to strip) still matches by `name` after `toError`'s
    // structured-clone coercion. adam's `HarnessError::Shape` is already the single, uniform
    // representation for every boundary-crossing failure regardless of the original JS value's
    // prototype, so `matches_the_ai_sdk_error_by_name` below (built from `ErrorShape` alone, with
    // no class/prototype involved) already exercises the same shape this case checks.
    mod is_no_output_generated_error {
        use super::*;

        #[test]
        fn matches_the_ai_sdk_error_by_name() {
            assert!(super::super::is_no_output_generated_error(
                &no_output_generated_error()
            ));
        }

        #[test]
        fn matches_when_nested_in_a_cause_chain() {
            let wrapped = wrapped("stream failed", no_output_generated_error());
            assert!(super::super::is_no_output_generated_error(&wrapped));
        }

        #[test]
        fn rejects_other_errors() {
            assert!(!super::super::is_no_output_generated_error(
                &HarnessError::message("No output generated.")
            ));
            assert!(!super::super::is_no_output_generated_error(
                &gateway_auth_error("denied")
            ));
        }
    }

    mod empty_model_response_error {
        use super::*;

        #[test]
        fn preserves_the_normalized_sdk_rejection_as_cause() {
            let sdk_error = no_output_generated_error();
            let error = HarnessError::EmptyModelResponse {
                cause: Some(Box::new(sdk_error.clone())),
                finish_reason: None,
            };
            assert_eq!(
                error.cause().map(HarnessError::link),
                Some(sdk_error.link())
            );
            assert!(error.error_message().contains("did not return a response"));
        }
    }

    mod content_filtered_model_response_error {
        use super::*;

        #[test]
        fn reports_safe_filtering_diagnostics_without_classifying_the_response_as_retryable() {
            let error = HarnessError::ContentFiltered {
                generation_id: Some("gen_filtered".into()),
            };
            assert_eq!(
                classify_model_call_error(&error),
                ModelCallErrorClass::Recoverable
            );
            assert_eq!(
                JsonValue::Object(extract_model_call_error_details(&error)),
                json!({ "finishReason": "content-filter", "generationId": "gen_filtered" })
            );
            assert_eq!(
                JsonValue::Object(extract_model_call_error_details(
                    &HarnessError::ContentFiltered {
                        generation_id: None
                    }
                )),
                json!({ "finishReason": "content-filter" })
            );
        }
    }

    mod classify_model_call_error {
        use super::*;

        #[test]
        fn admission_refusal_message_matches_string_error() {
            let message = "Model admission is paused. Ask the operator to restore access.";
            let model = ModelError::AdmissionRefused {
                reason: "model_admission_paused".into(),
                message: message.into(),
                retryable: true,
            };
            assert_eq!(model.to_string(), message);
            let typed = HarnessError::from(model);
            let plain = HarnessError::from(ModelError::other(message));
            assert_eq!(typed.error_message(), message);
            assert_eq!(typed.error_message(), plain.error_message());
        }

        #[test]
        fn admission_refusal_precedes_conflicting_semantic_catalog_causes() {
            for (name, tag, class) in [
                (
                    "AI_LoadAPIKeyError",
                    SemanticErrorTag::Config,
                    ModelCallErrorClass::Terminal,
                ),
                (
                    "GatewayRateLimitError",
                    SemanticErrorTag::Transient,
                    ModelCallErrorClass::Retry,
                ),
            ] {
                let plain = named(name, "Catalog wrapper");
                let summary = summarize_known_error(&plain).unwrap();
                assert!(summary.has_tag(tag), "{summary:?}");
                assert_eq!(classify_model_call_error(&plain), class);
                for retryable in [false, true] {
                    let wrapped = HarnessError::Shape(ErrorShape {
                        name: Some(name.into()),
                        message: "Catalog wrapper".into(),
                        cause: Some(Box::new(HarnessError::from(ModelError::AdmissionRefused {
                            reason: "model_admission_paused".into(),
                            message: "Admission is paused; please try again later.".into(),
                            retryable,
                        }))),
                        ..Default::default()
                    });
                    assert!(summarize_known_error(&wrapped).unwrap().has_tag(tag));
                    assert_eq!(
                        classify_model_call_error(&wrapped),
                        ModelCallErrorClass::Recoverable,
                        "{name}, retryable={retryable}"
                    );
                }
            }
        }

        #[test]
        fn admission_refusal_is_recoverable_without_automatic_retry() {
            for retryable in [false, true] {
                let model = ModelError::AdmissionRefused {
                    reason: "model_admission_paused".into(),
                    message: "Stream write failed: HTTP 503".into(),
                    retryable,
                };
                assert!(!model.is_retryable());
                assert_eq!(model.status_code(), None);
                let error = HarnessError::from(model);
                assert_eq!(
                    classify_model_call_error(&error),
                    ModelCallErrorClass::Recoverable
                );
                let wrapped = HarnessError::Shape(ErrorShape {
                    message: "upstream temporarily unavailable".into(),
                    status_code: Some(503),
                    cause: Some(Box::new(error)),
                    ..Default::default()
                });
                assert_eq!(
                    classify_model_call_error(&wrapped),
                    ModelCallErrorClass::Recoverable
                );
                assert_eq!(
                    extract_model_call_error_details(&wrapped)["retryable"],
                    json!(retryable)
                );
            }
        }

        #[test]
        fn returns_recoverable_for_an_empty_model_response_never_retry() {
            assert_eq!(
                classify_model_call_error(&HarnessError::EmptyModelResponse {
                    cause: None,
                    finish_reason: None,
                }),
                ModelCallErrorClass::Recoverable
            );
        }

        #[test]
        fn returns_terminal_for_a_turn_cancellation_even_when_marked_retryable() {
            assert_eq!(
                classify_model_call_error(&HarnessError::turn_cancelled()),
                ModelCallErrorClass::Terminal
            );

            let wrapped = HarnessError::Shape(ErrorShape {
                message: "socket hang up".into(),
                // A retryable signal the classifier must still not act on.
                status_code: Some(503),
                cause: Some(Box::new(HarnessError::turn_cancelled())),
                ..Default::default()
            });
            assert_eq!(
                classify_model_call_error(&wrapped),
                ModelCallErrorClass::Terminal
            );
        }

        #[test]
        fn returns_retry_when_the_model_client_marks_the_error_as_retryable() {
            let error = HarnessError::Model(std::sync::Arc::new(ModelError::ApiCall {
                retryable: None,
                provider: "gateway".into(),
                status: 529,
                message: "upstream flaky".into(),
                body: String::new(),
                data: None,
            }));
            assert_eq!(
                classify_model_call_error(&error),
                ModelCallErrorClass::Retry
            );
        }

        #[test]
        fn origin_retry_metadata_does_not_replace_the_frozen_runtime_status_policy() {
            for (status, retryable, expected) in [
                (429, false, ModelCallErrorClass::Retry),
                (500, false, ModelCallErrorClass::Retry),
                (400, false, ModelCallErrorClass::Terminal),
                (400, true, ModelCallErrorClass::Retry),
            ] {
                let model = ModelError::ApiCall {
                    provider: "openai.chat".into(),
                    status,
                    message: "fixture".into(),
                    body: String::new(),
                    data: None,
                    retryable: Some(retryable),
                };
                assert_eq!(model.is_retryable(), retryable);
                let error = HarnessError::Model(std::sync::Arc::new(model));
                assert_eq!(classify_model_call_error(&error), expected);
            }
        }

        #[test]
        fn returns_retry_for_anthropic_overloaded_stream_payloads() {
            let overloaded = HarnessError::Shape(ErrorShape {
                message: "Overloaded".into(),
                error_type: Some("overloaded_error".into()),
                ..Default::default()
            });
            assert_eq!(
                classify_model_call_error(&overloaded),
                ModelCallErrorClass::Retry
            );
            assert_eq!(
                classify_model_call_error(&wrapped("stream failed", overloaded)),
                ModelCallErrorClass::Retry
            );
        }

        #[test]
        fn returns_retry_for_http_statuses_the_model_client_treats_as_retryable() {
            for status_code in [408, 409, 429] {
                assert_eq!(
                    classify_model_call_error(&with_status("retryable", status_code)),
                    ModelCallErrorClass::Retry,
                    "status {status_code}"
                );
            }
        }

        #[test]
        fn returns_retry_for_5xx_server_errors() {
            for status_code in [500, 502, 503, 504] {
                assert_eq!(
                    classify_model_call_error(&with_status("server down", status_code)),
                    ModelCallErrorClass::Retry,
                    "status {status_code}"
                );
            }
        }

        #[test]
        fn returns_recoverable_for_ambiguous_gateway_internal_server_error_400_responses() {
            let error = gateway_model_call_error(GatewayCase {
                gateway_name: Some("GatewayInternalServerError"),
                gateway_type: Some("internal_server_error"),
                status_code: Some(400),
                upstream_status_code: Some(400),
                upstream_type: Some("internal_server_error"),
                ..Default::default()
            });
            assert_eq!(
                classify_model_call_error(&error),
                ModelCallErrorClass::Recoverable
            );
        }

        #[test]
        fn returns_recoverable_when_ai_gateway_billing_can_be_fixed_outside_the_session() {
            assert_eq!(
                classify_model_call_error(&with_status("payment required", 402)),
                ModelCallErrorClass::Recoverable
            );
        }

        #[test]
        fn returns_recoverable_for_ai_gateway_plan_errors() {
            for message in [
                "AI Gateway requires a valid credit card on file to service requests.",
                "Model call failed: Free tier users do not have access to this model.",
                "Model call failed: Free tier requests on this model are rate-limited.",
            ] {
                let error = HarnessError::Shape(ErrorShape {
                    name: Some("GatewayInvalidRequestError".into()),
                    message: message.into(),
                    status_code: Some(403),
                    error_type: Some("invalid_request_error".into()),
                    ..Default::default()
                });
                assert_eq!(
                    classify_model_call_error(&error),
                    ModelCallErrorClass::Recoverable,
                    "{message}"
                );
            }
        }

        #[test]
        fn returns_terminal_for_explicit_gateway_invalid_request_errors() {
            let error = gateway_model_call_error(GatewayCase {
                gateway_name: Some("GatewayInvalidRequestError"),
                gateway_type: Some("invalid_request_error"),
                status_code: Some(400),
                upstream_status_code: Some(400),
                upstream_type: Some("invalid_request_error"),
                ..Default::default()
            });
            assert_eq!(
                classify_model_call_error(&error),
                ModelCallErrorClass::Terminal
            );
        }

        #[test]
        fn returns_terminal_for_structural_4xx_errors() {
            for status_code in [400, 401, 403, 404, 413] {
                assert_eq!(
                    classify_model_call_error(&with_status("bad req", status_code)),
                    ModelCallErrorClass::Terminal,
                    "status {status_code}"
                );
            }
        }

        #[test]
        fn reads_status_code_off_the_cause_chain() {
            let outer = wrapped("gateway", with_status("upstream", 503));
            assert_eq!(
                classify_model_call_error(&outer),
                ModelCallErrorClass::Retry
            );
        }

        #[test]
        fn treats_known_network_failures_as_retry_worthy_by_structural_signals_only() {
            let econnreset = wrapped("socket error", coded("read ECONNRESET", "ECONNRESET"));
            assert_eq!(
                classify_model_call_error(&econnreset),
                ModelCallErrorClass::Retry
            );

            assert_eq!(
                classify_model_call_error(&HarnessError::message("fetch failed")),
                ModelCallErrorClass::Retry
            );

            for code in ["UND_ERR_BODY_TIMEOUT", "UND_ERR_HEADERS_TIMEOUT"] {
                let timeout = HarnessError::Shape(ErrorShape {
                    name: Some("TypeError".into()),
                    message: "request aborted".into(),
                    cause: Some(Box::new(coded("undici timeout", code))),
                    ..Default::default()
                });
                assert_eq!(
                    classify_model_call_error(&timeout),
                    ModelCallErrorClass::Retry,
                    "{code}"
                );
            }

            assert_eq!(
                classify_model_call_error(&HarnessError::type_error("terminated")),
                ModelCallErrorClass::Retry
            );

            // The old substring policy is gone: prose that merely mentions a network token no
            // longer forces a retry loop.
            assert_eq!(
                classify_model_call_error(&HarnessError::message("network configuration invalid")),
                ModelCallErrorClass::Recoverable
            );
            assert_eq!(
                classify_model_call_error(&HarnessError::message(
                    "provider terminated the request"
                )),
                ModelCallErrorClass::Recoverable
            );
        }

        #[test]
        fn falls_back_to_recoverable_for_unknown_errors_so_the_session_parks_instead_of_dying() {
            assert_eq!(
                classify_model_call_error(&HarnessError::message("mystery")),
                ModelCallErrorClass::Recoverable
            );
        }
    }

    mod describe_model_call_failure {
        use super::*;
        use crate::model_call_error::{ModelCallRecovery, describe_model_call_failure};

        fn stated(effect: FailureEffect, retryable: bool) -> HarnessError {
            HarnessError::from(ModelError::call_failed(
                "diagnostic text",
                effect,
                retryable,
                Some(1_500),
            ))
        }

        #[test]
        fn a_stated_effect_decides_the_class_the_code_and_the_recovery() {
            for (effect, retryable, class, code, recovery) in [
                (
                    FailureEffect::None,
                    true,
                    ModelCallErrorClass::Retry,
                    FailureCode::ModelCallUnavailable,
                    ModelCallRecovery::Reissue,
                ),
                (
                    FailureEffect::None,
                    false,
                    ModelCallErrorClass::Terminal,
                    FailureCode::ModelCallNotStarted,
                    ModelCallRecovery::Stop,
                ),
                (
                    FailureEffect::Unknown,
                    true,
                    ModelCallErrorClass::Recoverable,
                    FailureCode::ModelCallOutcomeUnknown,
                    ModelCallRecovery::Reissue,
                ),
                (
                    FailureEffect::Unknown,
                    false,
                    ModelCallErrorClass::Recoverable,
                    FailureCode::ModelCallOutcomeUnknown,
                    ModelCallRecovery::Stop,
                ),
                (
                    FailureEffect::Done,
                    true,
                    ModelCallErrorClass::Recoverable,
                    FailureCode::ModelReplyUnusable,
                    ModelCallRecovery::Stop,
                ),
            ] {
                let error = stated(effect, retryable);
                assert_eq!(classify_model_call_error(&error), class, "{effect:?}");
                let failure = describe_model_call_failure(&error);
                assert_eq!(failure.code, code, "{effect:?} {retryable}");
                assert_eq!(failure.effect, effect);
                assert_eq!(failure.recovery, recovery, "{effect:?} {retryable}");
                assert_eq!(failure.retry_after_ms, Some(1_500));
                assert_eq!(
                    failure.retryable,
                    retryable && effect != FailureEffect::Done
                );
            }
        }

        #[test]
        fn the_envelope_never_carries_the_diagnostic_text() {
            let envelope =
                describe_model_call_failure(&stated(FailureEffect::Unknown, true)).envelope();
            let text = serde_json::to_string(&envelope).unwrap();
            assert!(!text.contains("diagnostic text"), "{text}");
            assert!(!envelope.success);
        }

        #[test]
        fn an_unstated_effect_follows_from_what_is_known() {
            // Nobody classified it, so the model may have received the call.
            let unknown = describe_model_call_failure(&HarnessError::message("mystery"));
            assert_eq!(unknown.code, FailureCode::ModelCallFailed);
            assert_eq!(unknown.effect, FailureEffect::Unknown);
            assert_eq!(unknown.recovery, ModelCallRecovery::Reissue);

            // An answer with a status did nothing.
            let unavailable = describe_model_call_failure(&with_status("bad gateway", 502));
            assert_eq!(unavailable.code, FailureCode::ModelCallUnavailable);
            assert_eq!(unavailable.effect, FailureEffect::None);
            assert_eq!(unavailable.recovery, ModelCallRecovery::Reissue);

            // A client error that is not a provider refusal names its status.
            let rejected = describe_model_call_failure(&with_status("bad request", 400));
            assert_eq!(rejected.code, FailureCode::ModelCallRejected);
            assert_eq!(rejected.upstream_status, Some(400));
            assert_eq!(rejected.recovery, ModelCallRecovery::Stop);
            assert!(!rejected.retryable);

            let empty = describe_model_call_failure(&HarnessError::EmptyModelResponse {
                cause: None,
                finish_reason: None,
            });
            assert_eq!(empty.code, FailureCode::ModelReplyEmpty);
            assert_eq!(empty.recovery, ModelCallRecovery::Reissue);

            let filtered = describe_model_call_failure(&HarnessError::ContentFiltered {
                generation_id: None,
            });
            assert_eq!(filtered.code, FailureCode::ModelReplyFiltered);
            assert_eq!(filtered.recovery, ModelCallRecovery::Stop);
        }

        #[test]
        fn a_decision_for_a_person_is_never_reissued() {
            let refused = HarnessError::from(ModelError::AdmissionRefused {
                reason: "model_admission_paused".into(),
                message: "Admission is paused.".into(),
                retryable: true,
            });
            let payment = with_status("payment required", 402);
            let plan = HarnessError::Shape(ErrorShape {
                name: Some("GatewayInvalidRequestError".into()),
                message: "AI Gateway requires a valid credit card on file to service requests."
                    .into(),
                status_code: Some(403),
                error_type: Some("invalid_request_error".into()),
                ..Default::default()
            });
            for error in [refused, payment, plan] {
                let failure = describe_model_call_failure(&error);
                assert_eq!(failure.code, FailureCode::ModelAccessRefused, "{error:?}");
                assert_eq!(failure.recovery, ModelCallRecovery::Person, "{error:?}");
            }
        }
    }

    mod extract_upstream_rejection_message {
        use super::*;

        #[test]
        fn summarizes_gateway_400_model_request_failures_without_blaming_tool_input() {
            let summary =
                extract_upstream_rejection_message(&gateway_model_call_error(GatewayCase {
                    gateway_name: Some("GatewayInternalServerError"),
                    gateway_type: Some("internal_server_error"),
                    status_code: Some(400),
                    upstream_status_code: Some(400),
                    upstream_type: Some("internal_server_error"),
                    ..Default::default()
                }));

            assert_eq!(
                summary,
                Some(UpstreamRejectionSummary {
                    name: "AI Gateway model request rejected".into(),
                    message:
                        "AI Gateway rejected the model request before the agent produced a response."
                            .into(),
                })
            );
        }

        #[test]
        fn uses_nested_openai_error_code_messages_when_the_top_level_api_message_is_generic() {
            let data = json!({
                "error": {
                    "code": { "message": "The requested model does not support this tool." },
                    "message": "AI_APICallError",
                    "type": "invalid_request_error",
                },
            });
            let summary =
                extract_upstream_rejection_message(&direct_api_call_error(DirectApiCase {
                    data: Some(data.clone()),
                    response_body: Some(data.to_string()),
                    status_code: Some(400),
                    ..Default::default()
                }));

            assert_eq!(
                summary,
                Some(UpstreamRejectionSummary {
                    name: "Model provider API error".into(),
                    message: "The requested model does not support this tool.".into(),
                })
            );
        }

        #[test]
        fn uses_the_direct_api_error_message_when_there_is_no_response_body() {
            let summary =
                extract_upstream_rejection_message(&direct_api_call_error(DirectApiCase {
                    message: Some("No endpoints found for anthropic/claude-3.5-haiku"),
                    status_code: Some(404),
                    ..Default::default()
                }));

            assert_eq!(
                summary,
                Some(UpstreamRejectionSummary {
                    name: "Model provider API error".into(),
                    message: "No endpoints found for anthropic/claude-3.5-haiku".into(),
                })
            );
        }

        #[test]
        fn falls_back_to_http_status_and_response_body_for_direct_generic_api_call_errors() {
            let response_body = json!({
                "error": { "message": "AI_APICallError", "type": "invalid_request_error" },
            })
            .to_string();
            let summary =
                extract_upstream_rejection_message(&direct_api_call_error(DirectApiCase {
                    response_body: Some(response_body.clone()),
                    status_code: Some(400),
                    ..Default::default()
                }));

            assert_eq!(
                summary,
                Some(UpstreamRejectionSummary {
                    name: "Model provider API error".into(),
                    message: format!(
                        "Model provider API request failed (HTTP 400, invalid_request_error): {response_body}"
                    ),
                })
            );
        }

        #[test]
        fn does_not_promote_bare_parameter_names_from_the_error_body_to_the_summary() {
            let data = json!({
                "error": {
                    "message": "Bad Request",
                    "type": "invalid_request_error",
                    "param": "input",
                },
            });
            let summary =
                extract_upstream_rejection_message(&direct_api_call_error(DirectApiCase {
                    data: Some(data.clone()),
                    response_body: Some(data.to_string()),
                    status_code: Some(400),
                    ..Default::default()
                }))
                .expect("a summary");

            assert_ne!(summary.message, "input");
            assert!(
                summary
                    .message
                    .contains("Model provider API request failed (HTTP 400"),
                "{}",
                summary.message
            );
        }

        #[test]
        fn keeps_the_generic_framing_for_transient_upstream_failures() {
            let summary =
                extract_upstream_rejection_message(&gateway_model_call_error(GatewayCase {
                    gateway_name: Some("GatewayInternalServerError"),
                    gateway_type: Some("overloaded_error"),
                    status_code: Some(503),
                    upstream_message: Some("Service temporarily unavailable"),
                    upstream_status_code: Some(503),
                    upstream_type: Some("overloaded_error"),
                }));

            assert_eq!(summary, None);
        }
    }

    mod extract_unsupported_provider_tool_types {
        use super::*;

        /// A realistic AI Gateway 400 for a request that fanned out across providers: Anthropic
        /// primary 503, then fallbacks rejecting a provider-specific tool type.
        fn gateway_provider_tool_failure(
            unsupported_types: &[&str],
            omit_data: bool,
            truncate_response_body: bool,
        ) -> HarnessError {
            let mut provider_attempts = vec![json!({
                "provider": "anthropic",
                "credentialType": "system",
                "success": false,
                "error": "Service temporarily unavailable",
                "statusCode": 503,
            })];
            provider_attempts.extend(unsupported_types.iter().map(|kind| {
                json!({
                    "provider": "bedrock",
                    "credentialType": "system",
                    "success": false,
                    "error": format!("tool type '{kind}' is not supported for this model"),
                    "statusCode": 400,
                })
            }));
            let response_body_value = json!({
                "error": {
                    "message": "Bad Request",
                    "type": "AI_APICallError",
                    "param": {
                        "error": "Bad Request",
                        "statusCode": 400,
                        "name": "AI_APICallError",
                        "message": "Bad Request",
                        "isRetryable": false,
                        "type": "AI_APICallError",
                    },
                },
                "providerMetadata": {
                    "gateway": {
                        "routing": {
                            "originalModelId": "anthropic/claude-opus-4.7",
                            "resolvedProvider": "anthropic",
                            "fallbacksAvailable": ["bedrock", "vertexAnthropic"],
                            "canonicalSlug": "anthropic/claude-opus-4.7",
                            "modelAttemptCount": 1,
                            "modelAttempts": [{
                                "canonicalSlug": "anthropic/claude-opus-4.7",
                                "success": false,
                                "providerAttemptCount": provider_attempts.len(),
                                "providerAttempts": provider_attempts,
                            }],
                        },
                    },
                },
            });
            let full = response_body_value.to_string();
            // Truncate AFTER the upstream phrase but before the JSON is complete, so parsing
            // fails and the raw-string fallback runs.
            let response_body = if truncate_response_body {
                let cut = full.find("is not supported").expect("phrase present") + 30;
                format!("{}...<truncated>", &full[..cut])
            } else {
                full
            };
            let upstream = HarnessError::Shape(ErrorShape {
                name: Some("AI_APICallError".into()),
                message: "[object Object]".into(),
                status_code: Some(400),
                data: (!omit_data).then(|| response_body_value.clone()),
                response_body: Some(response_body),
                ..Default::default()
            });
            HarnessError::Shape(ErrorShape {
                name: Some("GatewayInternalServerError".into()),
                message: "GatewayInternalServerError: Bad Request".into(),
                status_code: Some(400),
                error_type: Some("internal_server_error".into()),
                cause: Some(Box::new(upstream)),
                ..Default::default()
            })
        }

        #[test]
        fn returns_the_upstream_tool_type_from_a_bedrock_fallback_rejection() {
            let error = gateway_provider_tool_failure(&["web_search_20250305"], false, false);
            assert_eq!(
                extract_unsupported_provider_tool_types(&error),
                vec!["web_search_20250305".to_string()]
            );
        }

        #[test]
        fn deduplicates_when_multiple_provider_attempts_reference_the_same_tool_type() {
            let error = gateway_provider_tool_failure(
                &["web_search_20250305", "web_search_20250305"],
                false,
                false,
            );
            assert_eq!(
                extract_unsupported_provider_tool_types(&error),
                vec!["web_search_20250305".to_string()]
            );
        }

        #[test]
        fn returns_multiple_types_when_distinct_tools_were_rejected() {
            let error = gateway_provider_tool_failure(
                &["web_search_20250305", "computer_20251022"],
                false,
                false,
            );
            let mut types = extract_unsupported_provider_tool_types(&error);
            types.sort();
            assert_eq!(
                types,
                vec![
                    "computer_20251022".to_string(),
                    "web_search_20250305".to_string()
                ]
            );
        }

        #[test]
        fn recovers_the_tool_type_from_a_truncated_response_body_via_raw_string_scan() {
            let error = gateway_provider_tool_failure(&["web_search_20250305"], true, true);
            assert_eq!(
                extract_unsupported_provider_tool_types(&error),
                vec!["web_search_20250305".to_string()]
            );
        }

        #[test]
        fn returns_empty_for_the_ambiguous_internal_server_error_case() {
            let inner_body = json!({
                "error": { "message": "Bad Request", "type": "internal_server_error" },
                "generationId": "gen_no_tool",
            });
            let upstream = HarnessError::Shape(ErrorShape {
                name: Some("AI_APICallError".into()),
                message: "[object Object]".into(),
                status_code: Some(400),
                data: Some(inner_body.clone()),
                response_body: Some(inner_body.to_string()),
                ..Default::default()
            });
            let error = HarnessError::Shape(ErrorShape {
                name: Some("GatewayInternalServerError".into()),
                message: "gateway".into(),
                status_code: Some(400),
                error_type: Some("internal_server_error".into()),
                cause: Some(Box::new(upstream)),
                ..Default::default()
            });
            assert!(extract_unsupported_provider_tool_types(&error).is_empty());
        }

        #[test]
        fn returns_empty_for_generic_structural_4xx_errors() {
            let error = HarnessError::Shape(ErrorShape {
                name: Some("AI_APICallError".into()),
                message: "invalid api key".into(),
                status_code: Some(401),
                ..Default::default()
            });
            assert!(extract_unsupported_provider_tool_types(&error).is_empty());
        }

        #[test]
        fn returns_empty_for_non_tool_not_supported_phrasing() {
            let upstream = HarnessError::Shape(ErrorShape {
                message: "[object Object]".into(),
                status_code: Some(400),
                response_body: Some(
                    r#"{"error":{"message":"streaming is not supported for this model"}}"#.into(),
                ),
                ..Default::default()
            });
            let error = HarnessError::Shape(ErrorShape {
                name: Some("GatewayInternalServerError".into()),
                message: "gateway".into(),
                status_code: Some(400),
                cause: Some(Box::new(upstream)),
                ..Default::default()
            });
            assert!(extract_unsupported_provider_tool_types(&error).is_empty());
        }

        #[test]
        fn returns_empty_for_plain_errors() {
            assert!(
                extract_unsupported_provider_tool_types(&HarnessError::message("mystery"))
                    .is_empty()
            );
        }
    }

    mod extract_model_call_error_details {
        use super::*;

        #[test]
        fn only_typed_admission_refusals_supply_admission_reason_metadata() {
            for retryable in [false, true] {
                let error = HarnessError::from(ModelError::AdmissionRefused {
                    reason: "model_admission_paused".into(),
                    message: "Admission is paused; please try again later.".into(),
                    retryable,
                });
                assert_eq!(
                    JsonValue::Object(extract_model_call_error_details(&error)),
                    json!({
                        "personFacingReason": "model_admission_paused",
                        "retryable": retryable,
                    })
                );
            }
            let spoof = json!({
                "personFacingReason": "model_admission_paused",
                "retryable": true,
                "name": "ModelAdmissionRefused",
                "error": {
                    "message": "model_admission_paused",
                    "personFacingReason": "model_admission_paused",
                    "retryable": true,
                },
            });
            for status in [400, 409] {
                for data in [None, Some(spoof.clone())] {
                    let error = HarnessError::from(ModelError::ApiCall {
                        provider: "fixture".into(),
                        status,
                        message: "model_admission_paused".into(),
                        body: spoof.to_string(),
                        data,
                        retryable: None,
                    });
                    let details = extract_model_call_error_details(&error);
                    assert!(!details.contains_key("personFacingReason"), "{details:?}");
                    assert!(!details.contains_key("retryable"), "{details:?}");
                    assert_eq!(
                        classify_model_call_error(&error),
                        if status == 409 {
                            ModelCallErrorClass::Retry
                        } else {
                            ModelCallErrorClass::Terminal
                        }
                    );
                }
            }
            let shaped = direct_api_call_error(DirectApiCase {
                data: Some(spoof.clone()),
                response_body: Some(spoof.to_string()),
                status_code: Some(409),
                ..Default::default()
            });
            for error in [
                shaped,
                named("ModelAdmissionRefused", "model_admission_paused"),
                HarnessError::from(ModelError::other("model_admission_paused")),
            ] {
                let details = extract_model_call_error_details(&error);
                assert!(!details.contains_key("personFacingReason"), "{details:?}");
                assert!(!details.contains_key("retryable"), "{details:?}");
            }
        }

        #[test]
        fn lifts_compact_gateway_diagnostics_out_of_a_huge_request_body() {
            let details =
                extract_model_call_error_details(&gateway_model_call_error(GatewayCase {
                    gateway_name: Some("GatewayInternalServerError"),
                    gateway_type: Some("internal_server_error"),
                    status_code: Some(400),
                    upstream_message: Some("Bad Request"),
                    upstream_status_code: Some(400),
                    upstream_type: Some("internal_server_error"),
                }));

            assert_eq!(details["gatewayName"], json!("GatewayInternalServerError"));
            assert_eq!(details["gatewayType"], json!("internal_server_error"));
            assert_eq!(details["generationId"], json!("gen_test"));
            assert!(
                details["responseBodySnippet"]
                    .as_str()
                    .expect("a snippet")
                    .contains("internal_server_error")
            );
            assert_eq!(details["statusCode"], json!(400));
            assert_eq!(details["upstreamMessage"], json!("Bad Request"));
            assert_eq!(details["upstreamStatusCode"], json!(400));
            assert_eq!(details["upstreamType"], json!("internal_server_error"));
        }

        #[test]
        fn keeps_direct_api_response_snippets_when_no_parsed_api_message_is_useful() {
            let response_body = json!({
                "error": { "message": "AI_APICallError", "type": "invalid_request_error" },
            })
            .to_string();
            let details = extract_model_call_error_details(&direct_api_call_error(DirectApiCase {
                response_body: Some(response_body.clone()),
                status_code: Some(400),
                ..Default::default()
            }));

            assert_eq!(details["responseBodySnippet"], json!(response_body));
            assert_eq!(details["statusCode"], json!(400));
            assert_eq!(details["upstreamMessage"], json!("AI_APICallError"));
            assert_eq!(details["upstreamStatusCode"], json!(400));
            assert_eq!(details["upstreamType"], json!("invalid_request_error"));
        }
    }
}
