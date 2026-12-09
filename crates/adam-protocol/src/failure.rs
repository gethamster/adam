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
/// internal address. Diagnostics stay in logs and traces under the same code.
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
    /// The model refused the request itself.
    ModelRequestRefused,
    /// The model configuration is not valid.
    ModelConfigurationInvalid,
    /// The model call needs a decision that only a person can make.
    ModelAccessRefused,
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
            FailureCode::ModelConfigurationInvalid => "model_configuration_invalid",
            FailureCode::ModelAccessRefused => "model_access_refused",
        }
    }

    /// What happened, in one fixed sentence.
    pub fn reason(self) -> &'static str {
        match self {
            FailureCode::SessionEffectOutcomeUnknown => {
                "Chief stopped before it could confirm the result of an operation."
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
            FailureCode::ModelConfigurationInvalid => "The model configuration is not valid.",
            FailureCode::ModelAccessRefused => "The model call was not permitted.",
        }
    }

    /// The one step the reader can take, in one fixed sentence.
    pub fn next(self) -> &'static str {
        match self {
            FailureCode::SessionEffectOutcomeUnknown => {
                "Ask the people who run this Hamster installation to check the interrupted operation before continuing."
            }
            FailureCode::ModelReplyEmpty
            | FailureCode::ModelCallOutcomeUnknown
            | FailureCode::ModelCallUnavailable
            | FailureCode::ModelCallFailed
            | FailureCode::ModelReplyUnusable => {
                "The work done before the call stands. Send a message to continue."
            }
            FailureCode::ModelReplyFiltered => "Change the request, then send it again.",
            FailureCode::ModelCallNotStarted => {
                "Send a message to try again. If it fails again, ask an administrator."
            }
            FailureCode::ModelRequestRefused => {
                "Start a new conversation, or select another model."
            }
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
            next: code.next().to_string(),
        }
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
