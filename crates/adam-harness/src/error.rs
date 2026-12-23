//! The harness error vocabulary.
//!
//! eve throws plain `Error` subclasses and classifies them later by walking the `cause` chain
//! for structural signals (`name`, `code`, `statusCode`, gateway `type`). [`HarnessError`] keeps
//! that shape explicit: every variant projects to one or more [`ErrorLink`]s, and the semantic
//! error catalog and the model-call classifier match on those links only.

use std::fmt;
use std::sync::Arc;

use adam_context::ContextError;
use adam_definitions::BoxError;
use adam_model::{FinishReason, ModelError};
use adam_protocol::{JsonObject, JsonValue};

use crate::semantic_errors::ErrorLink;
use crate::tool_output_serialization::ToolOutputSerializationError;

/// Error name of a cancelled turn (`TurnCancelledError`).
pub const TURN_CANCELLED_ERROR_NAME: &str = "TurnCancelledError";
/// Stable code of a failed dynamic model selection (`EVE_DYNAMIC_MODEL_SELECTION_FAILED`).
pub const DYNAMIC_MODEL_SELECTION_ERROR_CODE: &str = "EVE_DYNAMIC_MODEL_SELECTION_FAILED";

/// A generic throwable that crossed a boundary: keeps the fields the catalog matches on.
#[derive(Clone, Debug, Default)]
pub struct ErrorShape {
    pub name: Option<String>,
    pub message: String,
    pub code: Option<String>,
    pub status_code: Option<u16>,
    /// Gateway error body discriminator, when known.
    pub error_type: Option<String>,
    pub hint: Option<String>,
    /// Structured response body (`data`), when the failure carried one.
    pub data: Option<JsonValue>,
    /// Raw response body text, when the failure carried one.
    pub response_body: Option<String>,
    pub cause: Option<Box<HarnessError>>,
}

/// Every failure the harness can raise or observe.
#[derive(Clone, Debug)]
pub enum HarnessError {
    /// The turn was cancelled (`TurnCancelledError`); `session_limit_declined` marks the
    /// user's decline of a session-limit continuation prompt.
    TurnCancelled {
        message: String,
        session_limit_declined: bool,
    },
    /// The in-flight generation was superseded by steering (`GenerationSteeredError`).
    GenerationSteered,
    /// A model provider failure from `adam-model`.
    Model(Arc<ModelError>),
    /// The native provider-output watchdog expired (`ModelStreamStalledError`).
    ModelStreamStalled,
    /// A native compaction memory opening refused before the callback could be admitted.
    CompactionOpening(adam_context::keys::MemoryCompactionOpeningError),
    /// The actual fixed request or preserved conversation cannot fit its compaction budget.
    CompactionOverLimit {
        message: String,
    },
    /// A model call that produced no content (`EmptyModelResponseError`).
    EmptyModelResponse {
        cause: Option<Box<HarnessError>>,
        finish_reason: Option<FinishReason>,
    },
    /// Provider filtering is a completed rejection (`ContentFilteredModelResponseError`).
    ContentFiltered {
        generation_id: Option<String>,
    },
    /// A dynamic model resolver failed (`DynamicModelSelectionError`).
    DynamicModelSelection {
        message: String,
        cause: Option<Box<HarnessError>>,
    },
    /// An authored connection resolver failed before model admission. The native cause is
    /// private diagnostics; the safe message is all that reaches the event stream.
    DynamicConnectionResolution {
        message: String,
        cause: Arc<dyn std::error::Error + Send + Sync>,
    },
    /// The agent's own files did not reach its sandbox. The native cause is private
    /// diagnostics; the safe message is all that reaches the event stream.
    SandboxFiles {
        message: String,
        cause: Arc<dyn std::error::Error + Send + Sync>,
    },
    /// A trusted execution boundary failed (`BoundaryHookError`).
    BoundaryHook {
        message: String,
        cause: Option<Box<HarnessError>>,
    },
    /// The durable event stream rejected a write (`Stream write failed: HTTP ...`).
    SessionStreamWrite(crate::session_stream_write_error::SessionStreamWriteError),
    StreamWrite {
        message: String,
    },
    /// The ordered emitter refused an emit after closing.
    EmitterClosed,
    Context(ContextError),
    Serialization(ToolOutputSerializationError),
    /// A `TypeError` in eve: a contract violation on data shape.
    Type(String),
    /// A plain `Error` with a message.
    Message(String),
    /// Any other shape, including errors that crossed a workflow step boundary.
    Shape(ErrorShape),
}

impl HarnessError {
    pub(crate) fn is_compaction_over_limit(&self) -> bool {
        self.chain()
            .any(|error| matches!(error, Self::CompactionOverLimit { .. }))
    }

    pub fn message(message: impl Into<String>) -> Self {
        HarnessError::Message(message.into())
    }
    pub fn type_error(message: impl Into<String>) -> Self {
        HarnessError::Type(message.into())
    }
    pub fn turn_cancelled() -> Self {
        HarnessError::TurnCancelled {
            message: "The turn was cancelled.".into(),
            session_limit_declined: false,
        }
    }
    pub fn session_limit_declined() -> Self {
        HarnessError::TurnCancelled {
            message: "The user declined a fresh session token budget.".into(),
            session_limit_declined: true,
        }
    }
    pub fn dynamic_model_selection(cause: HarnessError) -> Self {
        if cause.is_dynamic_model_selection() {
            return cause;
        }
        HarnessError::DynamicModelSelection {
            message: cause.to_string(),
            cause: Some(Box::new(cause)),
        }
    }
    /// Marks only an authored connection preparation failure, retaining its native cause.
    /// Cancellation and critical cleanup failures keep their existing control meaning.
    pub fn dynamic_connection_resolution(error: BoxError) -> Self {
        if let Some(control) = control_error(error.as_ref()) {
            return control;
        }
        HarnessError::DynamicConnectionResolution {
            message: "Connection preparation failed. Send a new message to try again.".into(),
            cause: Arc::from(error),
        }
    }
    /// Marks only a failure to put the agent's own files into its sandbox, retaining its
    /// native cause. Cancellation and critical cleanup failures keep their control meaning.
    pub fn sandbox_files(error: BoxError) -> Self {
        if let Some(control) = control_error(error.as_ref()) {
            return control;
        }
        HarnessError::SandboxFiles {
            message: "The agent's files could not be written to its sandbox.".into(),
            cause: Arc::from(error),
        }
    }
    pub fn is_sandbox_files(&self) -> bool {
        matches!(self, HarnessError::SandboxFiles { .. })
    }
    /// Runtime-only classification; serialized error names or codes confer no authority.
    pub fn is_dynamic_connection_resolution(&self) -> bool {
        matches!(self, HarnessError::DynamicConnectionResolution { .. })
    }
    pub fn boundary_hook(cause: HarnessError) -> Self {
        HarnessError::BoundaryHook {
            message: cause.to_string(),
            cause: Some(Box::new(cause)),
        }
    }
    /// Wraps a boxed error, keeping a `HarnessError` payload intact when it is one.
    pub fn from_box(error: BoxError) -> Self {
        if let Some(writer) =
            crate::session_stream_write_error::find_session_stream_write_error(error.as_ref())
        {
            return Self::SessionStreamWrite(writer);
        }
        if let Some(opening) = crate::usage_handoff::find_compaction_opening_error(error.as_ref()) {
            return Self::CompactionOpening(opening);
        }
        match error.downcast::<HarnessError>() {
            Ok(harness) => *harness,
            Err(error) => match error.downcast::<ModelError>() {
                Ok(model) => HarnessError::Model(Arc::new(*model)),
                Err(error) => match error.downcast::<ContextError>() {
                    Ok(context) => HarnessError::Context(*context),
                    Err(error) => match error.downcast::<ToolOutputSerializationError>() {
                        Ok(serialization) => HarnessError::Serialization(*serialization),
                        Err(error) => HarnessError::Shape(ErrorShape {
                            message: error.to_string(),
                            ..Default::default()
                        }),
                    },
                },
            },
        }
    }
    pub fn is_dynamic_model_selection(&self) -> bool {
        self.chain()
            .any(|link| matches!(link, HarnessError::DynamicModelSelection { .. }))
            || self
                .links()
                .iter()
                .any(|link| link.code.as_deref() == Some(DYNAMIC_MODEL_SELECTION_ERROR_CODE))
    }
    pub fn is_boundary_hook(&self) -> bool {
        matches!(self, HarnessError::BoundaryHook { .. })
    }
    pub fn is_empty_model_response(&self) -> bool {
        matches!(self, HarnessError::EmptyModelResponse { .. })
    }
    pub fn empty_response_finish_reason(&self) -> Option<FinishReason> {
        match self {
            HarnessError::EmptyModelResponse { finish_reason, .. } => *finish_reason,
            _ => None,
        }
    }
    pub fn is_model_stream_stalled(&self) -> bool {
        self.chain()
            .any(|error| matches!(error, HarnessError::ModelStreamStalled))
    }
    pub fn is_content_filtered(&self) -> bool {
        matches!(self, HarnessError::ContentFiltered { .. })
    }
    pub fn is_generation_steered(&self) -> bool {
        matches!(self, HarnessError::GenerationSteered)
    }
    /// The cause chain, outermost first.
    pub fn chain(&self) -> impl Iterator<Item = &HarnessError> {
        let mut current = Some(self);
        std::iter::from_fn(move || {
            let error = current?;
            current = error.cause();
            Some(error)
        })
    }
    pub fn cause(&self) -> Option<&HarnessError> {
        match self {
            HarnessError::EmptyModelResponse { cause, .. }
            | HarnessError::DynamicModelSelection { cause, .. }
            | HarnessError::BoundaryHook { cause, .. } => cause.as_deref(),
            HarnessError::Shape(shape) => shape.cause.as_deref(),
            _ => None,
        }
    }
    /// The catalog-facing signals of this error alone.
    pub fn link(&self) -> ErrorLink {
        match self {
            HarnessError::TurnCancelled { message, .. } => ErrorLink {
                name: Some(TURN_CANCELLED_ERROR_NAME.into()),
                message: message.clone(),
                ..Default::default()
            },
            HarnessError::GenerationSteered => ErrorLink {
                name: Some("GenerationSteeredError".into()),
                message: "Model generation superseded by steering.".into(),
                ..Default::default()
            },
            HarnessError::Model(error) => model_error_link(error),
            HarnessError::CompactionOpening(opening) => ErrorLink {
                message: opening.to_string(),
                ..Default::default()
            },
            HarnessError::CompactionOverLimit { message } => ErrorLink {
                name: Some("CompactionOverLimitError".into()),
                message: message.clone(),
                ..Default::default()
            },
            HarnessError::ModelStreamStalled => ErrorLink {
                name: Some("ModelStreamStalledError".into()),
                message: "The model stopped responding. Please try again.".into(),
                ..Default::default()
            },
            HarnessError::EmptyModelResponse { .. } => ErrorLink {
                name: Some("EmptyModelResponseError".into()),
                message: "The model did not return a response. Please try again.".into(),
                ..Default::default()
            },
            HarnessError::ContentFiltered { .. } => ErrorLink {
                name: Some("ContentFilteredModelResponseError".into()),
                message: "The model provider filtered this response.".into(),
                ..Default::default()
            },
            HarnessError::DynamicModelSelection { message, .. } => ErrorLink {
                name: Some("DynamicModelSelectionError".into()),
                message: message.clone(),
                code: Some(DYNAMIC_MODEL_SELECTION_ERROR_CODE.into()),
                ..Default::default()
            },
            HarnessError::DynamicConnectionResolution { message, .. } => ErrorLink {
                name: Some("DynamicConnectionResolutionError".into()),
                message: message.clone(),
                ..Default::default()
            },
            HarnessError::SandboxFiles { message, .. } => ErrorLink {
                name: Some("SandboxFilesError".into()),
                message: message.clone(),
                ..Default::default()
            },
            HarnessError::BoundaryHook { message, .. } => ErrorLink {
                name: Some("BoundaryHookError".into()),
                message: message.clone(),
                ..Default::default()
            },
            HarnessError::SessionStreamWrite(writer) => ErrorLink {
                name: Some("SessionStreamWriteError".into()),
                message: writer.to_string(),
                ..Default::default()
            },
            HarnessError::StreamWrite { message } => ErrorLink {
                message: message.clone(),
                ..Default::default()
            },
            HarnessError::EmitterClosed => ErrorLink {
                name: Some("TypeError".into()),
                message: "Cannot emit after the ordered stream emitter has closed.".into(),
                ..Default::default()
            },
            HarnessError::Context(error) => ErrorLink {
                message: error.message().to_string(),
                ..Default::default()
            },
            HarnessError::Serialization(error) => ErrorLink {
                name: Some("ToolOutputSerializationError".into()),
                message: error.to_string(),
                ..Default::default()
            },
            HarnessError::Type(message) => ErrorLink {
                name: Some("TypeError".into()),
                message: message.clone(),
                ..Default::default()
            },
            HarnessError::Message(message) => ErrorLink {
                message: message.clone(),
                ..Default::default()
            },
            HarnessError::Shape(shape) => ErrorLink {
                name: shape.name.clone(),
                message: shape.message.clone(),
                code: shape.code.clone(),
                status_code: shape.status_code,
                error_type: shape.error_type.clone().or_else(|| {
                    read_gateway_type_from_body(shape.data.as_ref()).or_else(|| {
                        shape
                            .response_body
                            .as_deref()
                            .and_then(|body| serde_json::from_str::<JsonValue>(body).ok())
                            .and_then(|body| read_gateway_type_from_body(Some(&body)))
                    })
                }),
                hint: shape.hint.clone(),
            },
        }
    }
    /// The full cause chain projected into catalog signals, outermost first.
    pub fn links(&self) -> Vec<ErrorLink> {
        self.chain().map(HarnessError::link).collect()
    }
    /// `toErrorMessage`: the outermost message.
    pub fn error_message(&self) -> String {
        self.link().message
    }
    /// The structured response body of the outermost API failure on the chain, if any.
    pub fn response_data(&self) -> Option<JsonValue> {
        self.chain().find_map(|error| match error {
            HarnessError::Model(model) => match model.as_ref() {
                ModelError::ApiCall { data, .. } => data.clone(),
                _ => None,
            },
            HarnessError::Shape(shape) => shape.data.clone(),
            _ => None,
        })
    }
    /// The raw response body of the outermost API failure on the chain, if any.
    pub fn response_body(&self) -> Option<String> {
        self.chain().find_map(|error| match error {
            HarnessError::Model(model) => match model.as_ref() {
                ModelError::ApiCall { body, .. } => Some(body.clone()),
                _ => None,
            },
            HarnessError::Shape(shape) => shape.response_body.clone(),
            _ => None,
        })
    }
    /// `formatError`: a JSON-safe summary with the cause chain rendered into `detail`.
    pub fn format(&self, error_id: &str) -> JsonObject {
        let mut details = JsonObject::new();
        details.insert("errorId".into(), JsonValue::String(error_id.to_string()));
        details.insert("message".into(), JsonValue::String(self.error_message()));
        if let Some(name) = self.link().name
            && name != "Error"
        {
            details.insert("name".into(), JsonValue::String(name));
        }
        let detail = self
            .chain()
            .map(|error| {
                let link = error.link();
                match link.name {
                    Some(name) => format!("{name}: {}", link.message),
                    None => link.message,
                }
            })
            .collect::<Vec<_>>()
            .join("\n  caused by: ");
        details.insert("detail".into(), JsonValue::String(detail));
        details
    }
}

fn model_error_link(error: &ModelError) -> ErrorLink {
    match error {
        ModelError::AdmissionRefused { message, .. } => ErrorLink {
            name: Some("ModelAdmissionRefused".into()),
            message: message.clone(),
            ..Default::default()
        },
        ModelError::ApiCall {
            status,
            message,
            data,
            body,
            ..
        } => ErrorLink {
            name: Some("AI_APICallError".into()),
            message: message.clone(),
            code: data
                .as_ref()
                .and_then(read_provider_error_code)
                .or_else(|| {
                    serde_json::from_str::<JsonValue>(body)
                        .ok()
                        .as_ref()
                        .and_then(read_provider_error_code)
                }),
            status_code: Some(*status),
            error_type: read_gateway_type_from_body(data.as_ref()).or_else(|| {
                serde_json::from_str::<JsonValue>(body)
                    .ok()
                    .and_then(|body| read_gateway_type_from_body(Some(&body)))
            }),
            hint: None,
        },
        ModelError::Network { message, .. } => ErrorLink {
            name: Some("TypeError".into()),
            message: message.clone(),
            code: Some("ECONNRESET".into()),
            ..Default::default()
        },
        ModelError::Parse { message, .. } => ErrorLink {
            name: Some("AI_JSONParseError".into()),
            message: message.clone(),
            ..Default::default()
        },
        ModelError::Aborted => ErrorLink {
            name: Some("AbortError".into()),
            message: "model call aborted".into(),
            ..Default::default()
        },
        ModelError::Config(message) => ErrorLink {
            name: Some("AI_LoadAPIKeyError".into()),
            message: message.clone(),
            ..Default::default()
        },
        ModelError::Other(message) | ModelError::CallFailed { message, .. } => ErrorLink {
            message: message.clone(),
            ..Default::default()
        },
    }
}

fn read_provider_error_code(value: &JsonValue) -> Option<String> {
    let error = value
        .get("error")
        .or_else(|| {
            value
                .get("response")
                .and_then(|response| response.get("error"))
        })
        .unwrap_or(value);
    error
        .get("code")
        .and_then(JsonValue::as_str)
        .filter(|code| !code.is_empty())
        .map(str::to_string)
}

/// Reads the gateway error `type` discriminator from a parsed response body.
pub fn read_gateway_type_from_body(value: Option<&JsonValue>) -> Option<String> {
    let object = value?.as_object()?;
    if let Some(nested) = object.get("error").and_then(JsonValue::as_object)
        && let Some(kind) = nested.get("type").and_then(JsonValue::as_str)
    {
        return (!kind.is_empty()).then(|| kind.to_string());
    }
    object
        .get("type")
        .and_then(JsonValue::as_str)
        .filter(|kind| !kind.is_empty())
        .map(str::to_string)
}

impl fmt::Display for HarnessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.error_message())
    }
}

impl std::error::Error for HarnessError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            HarnessError::SessionStreamWrite(writer) => Some(writer),
            HarnessError::CompactionOpening(opening) => Some(opening),
            HarnessError::DynamicConnectionResolution { cause, .. }
            | HarnessError::SandboxFiles { cause, .. } => Some(cause.as_ref()),
            _ => None,
        }
    }
}

/// The failure in this chain that ends more than the current work: a rejected event write, a
/// failed boundary, a cancelled turn or a steered generation. It keeps its own meaning.
fn control_error(error: &(dyn std::error::Error + 'static)) -> Option<HarnessError> {
    if let Some(writer) = crate::session_stream_write_error::find_session_stream_write_error(error)
    {
        return Some(HarnessError::SessionStreamWrite(writer));
    }
    if let Some(boundary) = find_boundary_hook(error) {
        return Some(boundary.clone());
    }
    std::iter::successors(Some(error), |cause| cause.source())
        .filter_map(|cause| cause.downcast_ref::<HarnessError>())
        .find(|cause| {
            matches!(
                cause,
                HarnessError::TurnCancelled { .. } | HarnessError::GenerationSteered
            )
        })
        .cloned()
}

/// Finds a native boundary failure through Rust error sources and native harness causes.
/// Serialized error names and shapes never confer execution control.
pub fn find_boundary_hook<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a HarnessError> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(harness) = error.downcast_ref::<HarnessError>()
            && let Some(boundary) = harness.chain().find(|error| error.is_boundary_hook())
        {
            return Some(boundary);
        }
        current = error.source();
    }
    None
}

impl From<ModelError> for HarnessError {
    fn from(error: ModelError) -> Self {
        HarnessError::Model(Arc::new(error))
    }
}
impl From<ContextError> for HarnessError {
    fn from(error: ContextError) -> Self {
        HarnessError::Context(error)
    }
}
impl From<ToolOutputSerializationError> for HarnessError {
    fn from(error: ToolOutputSerializationError) -> Self {
        HarnessError::Serialization(error)
    }
}
impl From<adam_tasks::TaskError> for HarnessError {
    fn from(error: adam_tasks::TaskError) -> Self {
        HarnessError::Message(error.to_string())
    }
}
impl From<serde_json::Error> for HarnessError {
    fn from(error: serde_json::Error) -> Self {
        HarnessError::Type(error.to_string())
    }
}

pub type HarnessResult<T> = Result<T, HarnessError>;

/// `createErrorId`: a random UUID correlating one failure across log lines and events.
pub fn create_error_id() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[cfg(test)]
mod connection_resolution_tests {
    use super::*;
    use std::error::Error;

    #[derive(Debug, thiserror::Error)]
    #[error("private resolver input: token-private-fixture")]
    struct PrivateResolverFailure;

    #[test]
    fn connection_failure_preserves_native_private_cause_but_public_content_is_safe() {
        let error = HarnessError::dynamic_connection_resolution(Box::new(PrivateResolverFailure));
        assert!(error.is_dynamic_connection_resolution());
        assert!(
            error
                .source()
                .unwrap()
                .downcast_ref::<PrivateResolverFailure>()
                .is_some()
        );
        assert!(!error.to_string().contains("token-private-fixture"));
        assert!(!format!("{:?}", error.links()).contains("token-private-fixture"));
        let shaped = HarnessError::Shape(ErrorShape {
            name: Some("DynamicConnectionResolutionError".into()),
            code: Some("EVE_DYNAMIC_CONNECTION_RESOLUTION_FAILED".into()),
            ..Default::default()
        });
        assert!(!shaped.is_dynamic_connection_resolution());
    }

    #[test]
    fn sandbox_file_failure_keeps_its_cause_private_and_never_hides_a_cancel() {
        let error = HarnessError::sandbox_files(Box::new(PrivateResolverFailure));
        assert!(error.is_sandbox_files());
        assert!(!error.to_string().contains("token-private-fixture"));
        assert!(!format!("{:?}", error.links()).contains("token-private-fixture"));
        assert!(error.source().is_some());
        for control in [
            HarnessError::turn_cancelled(),
            HarnessError::GenerationSteered,
            HarnessError::boundary_hook(HarnessError::message("Cleanup unconfirmed.")),
        ] {
            let kept = HarnessError::sandbox_files(Box::new(control.clone()));
            assert_eq!(format!("{kept:?}"), format!("{control:?}"));
        }
    }

    #[tokio::test]
    async fn connection_failure_parks_and_retains_admitted_input_once() {
        let events = std::sync::Arc::new(parking_lot::Mutex::new(Vec::new()));
        let sink = events.clone();
        let emit: crate::types::HarnessEmitFn = Arc::new(move |event, _| {
            sink.lock().push(event);
            Box::pin(async { Ok(()) })
        });
        let input = crate::types::StepInput {
            message: Some(adam_protocol::UserContent::text("scheduled request")),
            ..Default::default()
        };
        let session = crate::types::HarnessSession {
            output_schema: Some(Default::default()),
            ..Default::default()
        };
        let error = HarnessError::dynamic_connection_resolution(Box::new(PrivateResolverFailure));
        let result = crate::tool_loop::recover_dynamic_connection_resolution(
            error,
            Some(&emit),
            &Default::default(),
            session,
            None,
            Some(&input),
        )
        .await
        .unwrap();
        assert!(result.next.is_park());
        assert_eq!(result.settled_turn.unwrap().is_error, Some(true));
        assert!(result.session.output_schema.is_none());
        assert_eq!(result.session.history.len(), 1);
        assert_eq!(
            result.session.history[0],
            adam_protocol::ModelMessage::user_text("scheduled request")
        );
        assert!(
            events
                .lock()
                .iter()
                .any(|event| matches!(event, adam_protocol::StreamEventBody::SessionWaiting(_)))
        );
        assert!(
            !events
                .lock()
                .iter()
                .any(|event| matches!(event, adam_protocol::StreamEventBody::SessionFailed(_)))
        );
    }

    #[test]
    fn connection_failure_does_not_reclassify_cancellation_or_critical_cleanup() {
        let cancelled =
            HarnessError::dynamic_connection_resolution(Box::new(HarnessError::turn_cancelled()));
        assert!(matches!(cancelled, HarnessError::TurnCancelled { .. }));
        let critical = HarnessError::dynamic_connection_resolution(Box::new(
            HarnessError::boundary_hook(HarnessError::message("Cleanup unconfirmed.")),
        ));
        assert!(critical.is_boundary_hook());
        assert!(!critical.is_dynamic_connection_resolution());
    }
}
