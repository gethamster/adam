//! Native ownership of a failed Session writer, independent of its transport or error text.
use std::collections::HashSet;
use std::error::Error;
use std::sync::Arc;

use adam_definitions::BoxError;

use crate::error::{HarnessError, HarnessResult};

/// A failed physical Session append. Serialized error names never recreate this ownership.
#[derive(Clone, Debug)]
pub struct SessionStreamWriteError {
    cause: Arc<dyn Error + Send + Sync>,
}

impl SessionStreamWriteError {
    /// Called only at the actual Session writer boundary (or by native boundary fixtures).
    #[doc(hidden)]
    pub fn from_writer(cause: BoxError) -> Self {
        Self {
            cause: Arc::from(cause),
        }
    }

    /// Whether two catches retain the same writer failure rather than minting a replacement.
    pub fn same_failure(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.cause, &other.cause)
    }
}

impl std::fmt::Display for SessionStreamWriteError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "A session stream write failed: {}", self.cause)
    }
}

impl Error for SessionStreamWriteError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

/// Finds only the native sentinel through both native Harness and standard Rust causes.
pub fn find_session_stream_write_error(
    error: &(dyn Error + 'static),
) -> Option<SessionStreamWriteError> {
    let mut pending = vec![error];
    let mut seen = HashSet::new();
    while let Some(error) = pending.pop() {
        if !seen.insert(error as *const dyn Error as *const ()) {
            continue;
        }
        if let Some(writer) = error.downcast_ref::<SessionStreamWriteError>() {
            return Some(writer.clone());
        }
        if let Some(harness) = error.downcast_ref::<HarnessError>() {
            for cause in harness.chain() {
                if let HarnessError::SessionStreamWrite(writer) = cause {
                    return Some(writer.clone());
                }
                if let Some(source) = cause.source() {
                    pending.push(source);
                }
            }
        }
        if let Some(cause) = error.source() {
            pending.push(cause);
        }
    }
    None
}

/// Stop the current invocation before cancellation, steering or model recovery can claim it.
pub(crate) fn throw_if_session_stream_dead(error: &HarnessError) -> HarnessResult<()> {
    match find_session_stream_write_error(error) {
        Some(writer) => Err(HarnessError::SessionStreamWrite(writer)),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::ErrorShape;

    #[derive(Debug, thiserror::Error)]
    #[error("outer wrapper")]
    struct Wrapper(#[source] BoxError);

    #[test]
    fn native_writer_identity_and_cause_survive_native_and_standard_wrappers() {
        let failure = SessionStreamWriteError::from_writer(Box::new(std::io::Error::other(
            "arbitrary transport failure",
        )));
        let error = HarnessError::Shape(ErrorShape {
            cause: Some(Box::new(HarnessError::SessionStreamWrite(failure.clone()))),
            ..Default::default()
        });
        let wrapped = Wrapper(Box::new(error));
        let found = find_session_stream_write_error(&wrapped).unwrap();
        assert!(found.same_failure(&failure));
        assert!(found.source().unwrap().is::<std::io::Error>());
        assert!(
            find_session_stream_write_error(&HarnessError::Shape(ErrorShape {
                name: Some("SessionStreamWriteError".into()),
                message: failure.to_string(),
                status_code: Some(503),
                ..Default::default()
            }))
            .is_none()
        );
        let boxed = HarnessError::from_box(Box::new(wrapped));
        assert!(
            find_session_stream_write_error(&boxed)
                .unwrap()
                .same_failure(&failure)
        );
    }
}
