//! Native admission failures for answers that no session can accept.
use std::error::Error;

/// Feedback for a response whose owner is authoritatively inactive.
pub const INACTIVE_REQUEST_NOTICE: &str =
    "This request is no longer active. Send a new message to start again.";
/// Status replacing a retired prompt's controls without attributing an answer.
pub const INACTIVE_PROMPT_LABEL: &str = "No longer active";

/// Preserves the owning runtime's not-active admission result for a channel response.
/// This native error is never reconstructed from an error message or arbitrary JSON.
#[derive(Clone, Copy, Debug, thiserror::Error)]
#[error("Cannot deliver inputResponses — the target session was not found via continuation token.")]
pub struct SessionNotActiveError {
    retryable: bool,
}
impl SessionNotActiveError {
    pub fn new(retryable: bool) -> Self {
        Self { retryable }
    }
    pub fn is_retryable(&self) -> bool {
        self.retryable
    }
}

/// Only a native nonretryable admission failure retires a prompt. Unknown, transient and
/// critical boundary errors remain failures, regardless of their text or serialized name.
pub fn is_unanswerable_response_error(error: &(dyn Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(inactive) = error.downcast_ref::<SessionNotActiveError>() {
            return !inactive.is_retryable();
        }
        current = error.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::adapter::{ChannelAdapter, ChannelBoundaryError};
    use crate::channel_address::{
        ChannelAddressDeliveryOptions, ChannelAddressInput, create_channel_address,
    };
    use crate::testing::{RecordingRuntime, SendOutcome};
    use adam_protocol::{InputResponse, SessionSendCommandResult};

    fn address(runtime: Arc<RecordingRuntime>) -> crate::channel_address::ChannelAddress {
        create_channel_address(
            &ChannelAddressInput {
                task_delivery_policy: None,
                adapter: ChannelAdapter::bare("test"),
                channel_name: "test".into(),
                metadata: None,
                runtime,
                turn_policy: None,
            },
            "pending",
        )
        .unwrap()
    }

    fn response() -> Vec<InputResponse> {
        vec![InputResponse {
            request_id: "REQ".into(),
            option_id: Some("approve".into()),
            text: None,
        }]
    }

    #[tokio::test]
    async fn inactive_response_preserves_native_retryability_and_never_starts_a_run() {
        let cases: [(SendOutcome, bool); 3] = [
            (
                || Ok(SessionSendCommandResult::SessionNotActive { retryable: None }),
                false,
            ),
            (
                || {
                    Ok(SessionSendCommandResult::SessionNotActive {
                        retryable: Some(false),
                    })
                },
                false,
            ),
            (
                || {
                    Ok(SessionSendCommandResult::SessionNotActive {
                        retryable: Some(true),
                    })
                },
                true,
            ),
        ];
        for (outcome, retryable) in cases {
            let runtime = Arc::new(RecordingRuntime {
                send_outcome: Some(outcome),
                ..Default::default()
            });
            let error = address(runtime.clone())
                .respond(response(), ChannelAddressDeliveryOptions::default())
                .await
                .expect_err("inactive response must fail admission");
            let inactive = error
                .downcast_ref::<SessionNotActiveError>()
                .expect("native type retained");
            assert_eq!(inactive.is_retryable(), retryable);
            assert_eq!(is_unanswerable_response_error(error.as_ref()), !retryable);
            assert_eq!(runtime.sends().len(), 1);
            assert!(
                runtime.created.lock().is_empty(),
                "a stale answer cannot start another run"
            );
        }
    }

    #[tokio::test]
    async fn inactive_response_does_not_reclassify_unknown_or_critical_runtime_failures() {
        let cases: [SendOutcome; 4] = [
            || {
                Err("Cannot deliver inputResponses — the target session was not found via continuation token.".into())
            },
            || Err(r#"{"name":"SessionNotActiveError","retryable":false}"#.into()),
            || {
                Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "session storage unavailable",
                )))
            },
            || {
                Err(Box::new(ChannelBoundaryError::new(
                    "Required cleanup failed.",
                )))
            },
        ];
        for (index, outcome) in cases.into_iter().enumerate() {
            let runtime = Arc::new(RecordingRuntime {
                send_outcome: Some(outcome),
                ..Default::default()
            });
            let error = address(runtime.clone())
                .respond(response(), Default::default())
                .await
                .expect_err("runtime failure must remain an error");
            assert!(!is_unanswerable_response_error(error.as_ref()));
            assert_eq!(
                error.downcast_ref::<ChannelBoundaryError>().is_some(),
                index == 3
            );
            assert!(runtime.created.lock().is_empty());
        }
    }

    #[test]
    fn inactive_response_classifier_follows_only_native_error_sources() {
        #[derive(Debug, thiserror::Error)]
        #[error("delivery failed")]
        struct Wrapped(#[source] SessionNotActiveError);
        assert!(is_unanswerable_response_error(&Wrapped(
            SessionNotActiveError::new(false)
        )));
        assert!(!is_unanswerable_response_error(&Wrapped(
            SessionNotActiveError::new(true)
        )));
    }
}
