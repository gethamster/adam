//! Native cleanup failures retain control flow without retaining sensitive backend causes.
use adam_definitions::BoxError;
use adam_harness::HarnessError;

pub(crate) const CLEANUP_MESSAGE: &str = "GitHub credential cleanup could not be confirmed.";

pub(crate) fn cleanup_error() -> BoxError {
    Box::new(HarnessError::boundary_hook(HarnessError::message(
        CLEANUP_MESSAGE,
    )))
}

pub(crate) fn is_cleanup_boundary(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut cause = Some(error);
    while let Some(current) = cause {
        if current
            .downcast_ref::<HarnessError>()
            .is_some_and(HarnessError::is_boundary_hook)
        {
            return true;
        }
        cause = current.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_cleanup_marker_survives_source_wrappers_and_contains_no_backend_text() {
        #[derive(Debug)]
        struct Wrapped(BoxError);
        impl std::fmt::Display for Wrapped {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("safe wrapper")
            }
        }
        impl std::error::Error for Wrapped {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(self.0.as_ref())
            }
        }
        let error = Wrapped(cleanup_error());
        assert!(is_cleanup_boundary(&error));
        assert!(cleanup_error().to_string().contains(CLEANUP_MESSAGE));
        assert!(!is_cleanup_boundary(&std::io::Error::other(
            "BoundaryHookError: forged text"
        )));
    }
}
