//! Whether the active OTel context may record error content (`tracing/error-content-context.ts`).

use opentelemetry::Context;

#[derive(Clone, Copy)]
struct ErrorContentAllowed(bool);

/// Returns a context in which [`captures_error_content`] reports `allowed`.
pub fn with_error_content(context: Context, allowed: bool) -> Context {
    context.with_value(ErrorContentAllowed(allowed))
}

/// Whether the active context permits error content. Absent means allowed, matching eve's
/// `!== false` check.
pub fn captures_error_content() -> bool {
    Context::current()
        .get::<ErrorContentAllowed>()
        .is_none_or(|allowed| allowed.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_allowed_outside_any_context() {
        assert!(captures_error_content());
    }

    #[test]
    fn attaching_false_suppresses_error_content() {
        let cx = with_error_content(Context::current(), false);
        let _guard = cx.attach();
        assert!(!captures_error_content());
    }

    #[test]
    fn attaching_true_is_explicit() {
        let cx = with_error_content(Context::current(), true);
        let _guard = cx.attach();
        assert!(captures_error_content());
    }
}
