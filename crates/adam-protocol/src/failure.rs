//! The failure envelope: one shape for every failure an agent can meet.
//!
//! A failed call is a result. Whoever reads the envelope, the harness for a model call or the
//! model for a tool call, decides from `effect` and `retryable` whether to make the call again.

use serde::{Deserialize, Serialize};

/// Whether the failed action happened.
///
/// A reader repeats a `None` freely, repeats an `Unknown` only when the action reads or
/// carries an operation ID, and never repeats a `Done`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FailureEffect {
    /// Nothing was done.
    None,
    /// The action may have been done.
    Unknown,
    /// The action was done and only its report failed.
    Done,
}

impl FailureEffect {
    pub fn as_str(self) -> &'static str {
        match self {
            FailureEffect::None => "none",
            FailureEffect::Unknown => "unknown",
            FailureEffect::Done => "done",
        }
    }
}

/// The closed set of failure codes.
///
/// A new failure adds a code here with its two sentences. It does not write its own sentence
/// at the call site: `reason` and `next` never carry a provider name, upstream text or an
/// internal address. Diagnostics stay in logs and traces under the same code. The one
/// exception is the HTTP status of a rejected model call, which
/// [`FailureEnvelope::with_upstream_status`] names in `reason` with its standard phrase.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum FailureCode {
    /// A restarted Session cannot prove the result of an admitted operation.
    SessionEffectOutcomeUnknown,
    /// The model answered with no text and no tool call.
    ModelReplyEmpty,
    /// The model may have received the call, and its reply did not arrive.
    ModelCallOutcomeUnknown,
    /// The model or the route to it could not take the call.
    ModelCallUnavailable,
    /// The call failed and the failure did not say how far it got.
    ModelCallFailed,
    /// The model finished the call, and its reply cannot be used.
    ModelReplyUnusable,
    /// The model provider filtered the reply.
    ModelReplyFiltered,
    /// The call was not sent to the model, and sending it again now does not help.
    ModelCallNotStarted,
    /// The model refused the request itself: a provider's content or policy refusal.
    ModelRequestRefused,
    /// The conversation does not fit in the model's context, and a new one has room.
    ConversationTooLong,
    /// What the agent sends with every message leaves this model no room for a conversation,
    /// so a new conversation does not fit either.
    ModelContextTooSmall,
    /// Something on the route to the model answered the call with a client error that is not
    /// a refusal (a relay's bare 403, an unknown model, a malformed request).
    ModelCallRejected,
    /// The model configuration is not valid.
    ModelConfigurationInvalid,
    /// The model call needs a decision that only a person can make.
    ModelAccessRefused,
    /// The agent could not settle which model to call, so this step called none. An earlier
    /// step of the turn may have done work.
    ModelChoiceFailed,
    /// The agent's own files did not reach its sandbox, so this step called no model. An
    /// earlier step of the turn may have done work.
    SandboxFilesNotWritten,
}

impl FailureCode {
    pub fn as_str(self) -> &'static str {
        match self {
            FailureCode::SessionEffectOutcomeUnknown => "session_effect_outcome_unknown",
            FailureCode::ModelReplyEmpty => "model_reply_empty",
            FailureCode::ModelCallOutcomeUnknown => "model_call_outcome_unknown",
            FailureCode::ModelCallUnavailable => "model_call_unavailable",
            FailureCode::ModelCallFailed => "model_call_failed",
            FailureCode::ModelReplyUnusable => "model_reply_unusable",
            FailureCode::ModelReplyFiltered => "model_reply_filtered",
            FailureCode::ModelCallNotStarted => "model_call_not_started",
            FailureCode::ModelRequestRefused => "model_request_refused",
            FailureCode::ConversationTooLong => "conversation_too_long",
            FailureCode::ModelContextTooSmall => "model_context_too_small",
            FailureCode::ModelCallRejected => "model_call_rejected",
            FailureCode::ModelConfigurationInvalid => "model_configuration_invalid",
            FailureCode::ModelAccessRefused => "model_access_refused",
            FailureCode::ModelChoiceFailed => "model_choice_failed",
            FailureCode::SandboxFilesNotWritten => "sandbox_files_not_written",
        }
    }

    /// What happened, in one fixed sentence.
    pub fn reason(self) -> &'static str {
        match self {
            FailureCode::SessionEffectOutcomeUnknown => {
                "The session stopped before it could confirm the result of an operation."
            }
            FailureCode::ModelReplyEmpty => "The model gave an empty reply.",
            FailureCode::ModelCallOutcomeUnknown => "The reply to a model call did not arrive.",
            FailureCode::ModelCallUnavailable => "The model did not answer.",
            FailureCode::ModelCallFailed => "A model call failed.",
            FailureCode::ModelReplyUnusable => {
                "The model finished a call, but its reply cannot be used."
            }
            FailureCode::ModelReplyFiltered => "The model provider filtered the reply.",
            FailureCode::ModelCallNotStarted => "The model call did not start.",
            FailureCode::ModelRequestRefused => "The model refused the request.",
            FailureCode::ConversationTooLong => {
                "This conversation does not fit in the model's context."
            }
            FailureCode::ModelContextTooSmall => {
                "This model's context is too small for this agent."
            }
            FailureCode::ModelCallRejected => "The model call was rejected.",
            FailureCode::ModelConfigurationInvalid => "The model configuration is not valid.",
            FailureCode::ModelAccessRefused => "The model call was not permitted.",
            FailureCode::ModelChoiceFailed => {
                "The model for this conversation could not be chosen."
            }
            FailureCode::SandboxFilesNotWritten => {
                "The agent could not write its working files to its sandbox."
            }
        }
    }

    /// The one step the reader can take, in one fixed sentence.
    pub fn next(self) -> &'static str {
        match self {
            FailureCode::SessionEffectOutcomeUnknown => {
                "Ask an administrator to check the interrupted operation before continuing."
            }
            FailureCode::ModelReplyEmpty
            | FailureCode::ModelCallOutcomeUnknown
            | FailureCode::ModelCallUnavailable
            | FailureCode::ModelCallFailed
            | FailureCode::ModelReplyUnusable
            | FailureCode::ModelChoiceFailed
            | FailureCode::SandboxFilesNotWritten => {
                "The work done before the call stands. Send a message to continue."
            }
            FailureCode::ModelReplyFiltered => "Change the request, then send it again.",
            FailureCode::ModelCallNotStarted | FailureCode::ModelCallRejected => {
                "Send a message to try again. If it fails again, ask an administrator."
            }
            FailureCode::ModelRequestRefused => {
                "Start a new conversation, or select another model."
            }
            FailureCode::ConversationTooLong => {
                "Start a new conversation with a short message, or select a model with a larger context."
            }
            FailureCode::ModelContextTooSmall => "Select a model with a larger context.",
            FailureCode::ModelConfigurationInvalid => {
                "Ask an administrator to check the model settings."
            }
            FailureCode::ModelAccessRefused => {
                "Check the model access and its budget, then send a message to continue."
            }
        }
    }
}

/// A typed failure. `success` is always `false`.
///
/// `code` is a string on the wire so that a reader built before a code was added still reads
/// the envelope. Build one with [`FailureEnvelope::new`], which takes a [`FailureCode`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FailureEnvelope {
    pub success: bool,
    pub code: String,
    pub reason: String,
    pub effect: FailureEffect,
    /// Whether the same call can succeed later without a change.
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_after_ms: Option<u64>,
    /// The HTTP status the route to the model answered with, when `reason` names it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_status: Option<u16>,
    pub next: String,
}

impl FailureEnvelope {
    pub fn new(
        code: FailureCode,
        effect: FailureEffect,
        retryable: bool,
        retry_after_ms: Option<u64>,
    ) -> Self {
        FailureEnvelope {
            success: false,
            code: code.as_str().to_string(),
            reason: code.reason().to_string(),
            effect,
            retryable,
            retry_after_ms,
            upstream_status: None,
            next: code.next().to_string(),
        }
    }

    /// The same envelope, naming the HTTP status the route to the model answered with:
    /// `Model call failed: HTTP 403 Forbidden from the model route.`
    pub fn with_upstream_status(self, status: u16) -> Self {
        FailureEnvelope {
            reason: format!(
                "Model call failed: HTTP {status} {} from the model route.",
                client_error_phrase(status)
            ),
            upstream_status: Some(status),
            ..self
        }
    }
}

/// The standard phrase of an HTTP status a model call is rejected with.
fn client_error_phrase(status: u16) -> &'static str {
    match status {
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        407 => "Proxy Authentication Required",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        411 => "Length Required",
        412 => "Precondition Failed",
        413 => "Content Too Large",
        414 => "URI Too Long",
        415 => "Unsupported Media Type",
        416 => "Range Not Satisfiable",
        417 => "Expectation Failed",
        421 => "Misdirected Request",
        422 => "Unprocessable Entity",
        423 => "Locked",
        424 => "Failed Dependency",
        425 => "Too Early",
        426 => "Upgrade Required",
        428 => "Precondition Required",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        451 => "Unavailable For Legal Reasons",
        other if (400..500).contains(&other) => "Client Error",
        other if (500..600).contains(&other) => "Server Error",
        _ => "Error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn serializes_the_envelope_of_the_decision_record() {
        let envelope = FailureEnvelope::new(
            FailureCode::ModelCallUnavailable,
            FailureEffect::None,
            true,
            Some(2000),
        );
        assert_eq!(
            serde_json::to_value(&envelope).unwrap(),
            json!({
                "success": false,
                "code": "model_call_unavailable",
                "reason": "The model did not answer.",
                "effect": "none",
                "retryable": true,
                "retryAfterMs": 2000,
                "next": "The work done before the call stands. Send a message to continue.",
            })
        );
    }

    #[test]
    fn a_rejected_call_names_its_upstream_status() {
        let envelope = FailureEnvelope::new(
            FailureCode::ModelCallRejected,
            FailureEffect::None,
            false,
            None,
        )
        .with_upstream_status(403);
        assert_eq!(
            serde_json::to_value(&envelope).unwrap(),
            json!({
                "success": false,
                "code": "model_call_rejected",
                "reason": "Model call failed: HTTP 403 Forbidden from the model route.",
                "effect": "none",
                "retryable": false,
                "upstreamStatus": 403,
                "next": "Send a message to try again. If it fails again, ask an administrator.",
            })
        );
        let read: FailureEnvelope =
            serde_json::from_value(serde_json::to_value(&envelope).unwrap()).unwrap();
        assert_eq!(read, envelope);
    }

    #[test]
    fn reads_a_code_added_by_a_later_release() {
        let envelope: FailureEnvelope = serde_json::from_value(json!({
            "success": false,
            "code": "a_code_from_a_later_release",
            "reason": "Something failed.",
            "effect": "unknown",
            "retryable": false,
            "next": "Send a message to continue.",
        }))
        .unwrap();
        assert_eq!(envelope.code, "a_code_from_a_later_release");
        assert_eq!(envelope.effect, FailureEffect::Unknown);
        assert_eq!(envelope.retry_after_ms, None);
    }
}
